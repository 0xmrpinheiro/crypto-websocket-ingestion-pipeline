use anyhow::Context;
use crypto_shared::NormalizedMessage;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{Connection, PgConnection};
use std::future::Future;
use std::time::Duration;
use tokio::time::timeout;

static MIGRATOR: Migrator = sqlx::migrate!("../../migrations");

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// A statement without an answer for this long counts as failed and is retried.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);
/// Shorter limits inside PostgreSQL, in milliseconds. They end the transaction of a
/// connection that broke without PostgreSQL noticing, which would block every retry.
const SERVER_LIMITS: [(&str, &str); 2] =
    [("statement_timeout", "20000"), ("idle_in_transaction_session_timeout", "20000")];

/// Connect to PostgreSQL and bring the schema up to date.
pub async fn connect(url: &str) -> anyhow::Result<PgPool> {
    let options: PgConnectOptions = url.parse()?;

    // Without SERVER_LIMITS: a migration of a big table takes long.
    let connect = PgConnection::connect_with(&options);
    let mut connection =
        timeout(CONNECT_TIMEOUT, connect).await.context("connecting to PostgreSQL")??;
    MIGRATOR.run(&mut connection).await?;
    connection.close().await?;

    let pool = PgPoolOptions::new().acquire_timeout(CONNECT_TIMEOUT);
    Ok(pool.connect_with(options.options(SERVER_LIMITS)).await?)
}

/// What [`write`] did. Messages that were already stored count nowhere.
#[derive(Debug, Default, PartialEq)]
pub struct Written {
    pub trades: u64,
    pub agg_trades: u64,
    pub order_books: u64,
    pub klines: u64,
    /// Index and error of each message that PostgreSQL cannot store.
    pub rejected: Vec<(usize, String)>,
    /// Index of each message that was stored now, and not before.
    pub stored: Vec<usize>,
}

impl Written {
    fn add(&mut self, index: usize, message: &NormalizedMessage, rows: u64) {
        match message {
            NormalizedMessage::Trade(_) => self.trades += rows,
            NormalizedMessage::AggTrade(_) => self.agg_trades += rows,
            NormalizedMessage::OrderBook(_) => self.order_books += rows,
            NormalizedMessage::Kline(_) => self.klines += rows,
        }
        if rows > 0 {
            self.stored.push(index);
        }
    }

    /// Rows stored now, of every kind.
    pub fn rows(&self) -> u64 {
        self.trades + self.agg_trades + self.order_books + self.klines
    }
}

/// Store all messages in one transaction. A bad row does not affect the others.
///
/// After an error the same call can be repeated: rows already stored are skipped. So is
/// a candle whose open time is stored already, so pass only closed candles.
pub async fn write(pool: &PgPool, messages: &[&NormalizedMessage]) -> sqlx::Result<Written> {
    let mut connection = pool.acquire().await?;
    let result = match write_together(&mut connection, messages).await {
        Err(error) if is_bad_row(&error) => write_one_by_one(&mut connection, messages).await,
        result => result,
    };
    if result.is_err() {
        // It may be dead with an open transaction, so close it instead of using it again.
        drop(connection.detach());
    }
    result
}

async fn write_together(
    connection: &mut PgConnection,
    messages: &[&NormalizedMessage],
) -> sqlx::Result<Written> {
    let mut written = Written::default();
    let mut tx = in_time(connection.begin()).await?;
    for (index, message) in messages.iter().enumerate() {
        written.add(index, message, insert(&mut tx, message).await?);
    }
    in_time(tx.commit()).await?;
    Ok(written)
}

/// A failed statement cancels its whole transaction, so each row gets a savepoint.
async fn write_one_by_one(
    connection: &mut PgConnection,
    messages: &[&NormalizedMessage],
) -> sqlx::Result<Written> {
    let mut written = Written::default();
    let mut tx = in_time(connection.begin()).await?;
    for (index, message) in messages.iter().enumerate() {
        let mut savepoint = in_time(tx.begin()).await?;
        match insert(&mut savepoint, message).await {
            Ok(rows) => {
                in_time(savepoint.commit()).await?;
                written.add(index, message, rows);
            }
            Err(error) if is_bad_row(&error) => {
                in_time(savepoint.rollback()).await?;
                written.rejected.push((index, error.to_string()));
            }
            Err(error) => return Err(error),
        }
    }
    in_time(tx.commit()).await?;
    Ok(written)
}

async fn in_time<T>(work: impl Future<Output = sqlx::Result<T>>) -> sqlx::Result<T> {
    match timeout(STATEMENT_TIMEOUT, work).await {
        Ok(result) => result,
        Err(_) => Err(sqlx::Error::Io(std::io::ErrorKind::TimedOut.into())),
    }
}

async fn insert(connection: &mut PgConnection, message: &NormalizedMessage) -> sqlx::Result<u64> {
    let query = match message {
        NormalizedMessage::Trade(trade) => sqlx::query(
            r#"
            INSERT INTO trades (stream_id, symbol, trade_id, price, quantity, quote_quantity, timestamp, is_buyer_maker)
            VALUES ($1, $2, $3, $4::text::numeric, $5::text::numeric, trim_scale($4::text::numeric * $5::text::numeric), $6, $7)
            ON CONFLICT (symbol, trade_id) DO NOTHING
            "#,
        )
        .bind(&trade.stream_id)
        .bind(&trade.symbol)
        .bind(trade.trade_id as i64)
        .bind(&trade.price)
        .bind(&trade.quantity)
        .bind(trade.timestamp)
        .bind(trade.is_buyer_maker),
        NormalizedMessage::OrderBook(book) => sqlx::query(
            r#"
            INSERT INTO order_books (stream_id, symbol, timestamp, first_update_id, final_update_id, bids, asks)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (stream_id, final_update_id) DO NOTHING
            "#,
        )
        .bind(&book.stream_id)
        .bind(&book.symbol)
        .bind(book.timestamp)
        .bind(book.first_update_id as i64)
        .bind(book.final_update_id as i64)
        .bind(sqlx::types::Json(&book.bids))
        .bind(sqlx::types::Json(&book.asks)),
        NormalizedMessage::AggTrade(trade) => sqlx::query(
            r#"
            INSERT INTO agg_trades (stream_id, symbol, agg_trade_id, price, quantity, first_trade_id, last_trade_id, timestamp, is_buyer_maker)
            VALUES ($1, $2, $3, $4::text::numeric, $5::text::numeric, $6, $7, $8, $9)
            ON CONFLICT (symbol, agg_trade_id) DO NOTHING
            "#,
        )
        .bind(&trade.stream_id)
        .bind(&trade.symbol)
        .bind(trade.agg_trade_id as i64)
        .bind(&trade.price)
        .bind(&trade.quantity)
        .bind(trade.first_trade_id as i64)
        .bind(trade.last_trade_id as i64)
        .bind(trade.timestamp)
        .bind(trade.is_buyer_maker),
        NormalizedMessage::Kline(kline) => sqlx::query(
            r#"
            INSERT INTO klines (stream_id, symbol, "interval", open_time, close_time, open, high, low, close,
                                volume, quote_volume, taker_buy_volume, taker_buy_quote_volume,
                                trade_count, first_trade_id, last_trade_id)
            VALUES ($1, $2, $3, $4, $5, $6::text::numeric, $7::text::numeric, $8::text::numeric,
                    $9::text::numeric, $10::text::numeric, $11::text::numeric, $12::text::numeric,
                    $13::text::numeric, $14, $15, $16)
            ON CONFLICT (symbol, "interval", open_time) DO NOTHING
            "#,
        )
        .bind(&kline.stream_id)
        .bind(&kline.symbol)
        .bind(&kline.interval)
        .bind(kline.open_time)
        .bind(kline.close_time)
        .bind(&kline.open)
        .bind(&kline.high)
        .bind(&kline.low)
        .bind(&kline.close)
        .bind(&kline.volume)
        .bind(&kline.quote_volume)
        .bind(&kline.taker_buy_volume)
        .bind(&kline.taker_buy_quote_volume)
        .bind(kline.trade_count as i64)
        .bind(kline.first_trade_id)
        .bind(kline.last_trade_id),
    };
    Ok(in_time(query.execute(connection)).await?.rows_affected())
}

/// Whether the row itself is at fault. Every other error (lost connection,
/// shutdown, full disk, deadlock, ...) can go away and must be retried.
fn is_bad_row(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Database(error) => error.code().is_some_and(|code| is_bad_row_code(&code)),
        _ => false,
    }
}

/// SQLSTATE class 22 is "data exception", class 23 "integrity constraint violation",
/// class 54 "program limit exceeded" (for example a text too long for an index).
fn is_bad_row_code(code: &str) -> bool {
    ["22", "23", "54"].iter().any(|class| code.starts_with(class))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_migrations_have_no_carriage_returns() {
        assert_eq!(MIGRATOR.iter().count(), 3);
        for migration in MIGRATOR.iter() {
            assert!(!migration.sql.as_str().contains('\r'), "{}", migration.description);
        }
    }

    #[test]
    fn only_data_errors_blame_the_row() {
        for code in ["22P02", "22003", "22021", "22P05", "23502", "23514", "54000"] {
            assert!(is_bad_row_code(code), "{code}");
        }
        for code in ["08006", "25P02", "40001", "40P01", "42P01", "53100", "53300", "57014"] {
            assert!(!is_bad_row_code(code), "{code}");
        }
        for code in ["57P01", "57P03", "58030", "XX000"] {
            assert!(!is_bad_row_code(code), "{code}");
        }
        assert!(!is_bad_row(&sqlx::Error::PoolTimedOut));
        assert!(!is_bad_row(&sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into())));
    }
}
