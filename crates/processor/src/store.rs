use crypto_shared::NormalizedMessage;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{Connection, PgConnection};
use std::future::Future;
use std::time::Duration;

static MIGRATOR: Migrator = sqlx::migrate!("../../migrations");

const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);
/// A statement without an answer for this long counts as failed and is retried.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);

/// Connect to PostgreSQL and bring the schema up to date.
pub async fn connect(url: &str) -> anyhow::Result<PgPool> {
    let pool = PgPoolOptions::new().acquire_timeout(ACQUIRE_TIMEOUT).connect(url).await?;
    MIGRATOR.run(&pool).await?;
    Ok(pool)
}

/// What [`write`] did. Messages that were already stored count nowhere.
#[derive(Debug, Default, PartialEq)]
pub struct Written {
    pub trades: u64,
    pub order_books: u64,
    /// Index and error of each message that PostgreSQL cannot store.
    pub rejected: Vec<(usize, String)>,
}

impl Written {
    fn add(&mut self, message: &NormalizedMessage, rows: u64) {
        match message {
            NormalizedMessage::Trade(_) => self.trades += rows,
            NormalizedMessage::OrderBook(_) => self.order_books += rows,
        }
    }
}

/// Store all messages in one transaction. A bad row does not affect the others.
///
/// After an error the same call can be repeated: rows already stored are skipped.
pub async fn write(pool: &PgPool, messages: &[&NormalizedMessage]) -> sqlx::Result<Written> {
    match write_together(pool, messages).await {
        Err(error) if is_bad_row(&error) => write_one_by_one(pool, messages).await,
        result => result,
    }
}

async fn write_together(pool: &PgPool, messages: &[&NormalizedMessage]) -> sqlx::Result<Written> {
    let mut written = Written::default();
    let mut tx = pool.begin().await?;
    for message in messages {
        written.add(message, insert(&mut tx, message).await?);
    }
    in_time(tx.commit()).await?;
    Ok(written)
}

/// A failed statement cancels its whole transaction, so each row gets a savepoint.
async fn write_one_by_one(pool: &PgPool, messages: &[&NormalizedMessage]) -> sqlx::Result<Written> {
    let mut written = Written::default();
    let mut tx = pool.begin().await?;
    for (index, message) in messages.iter().enumerate() {
        let mut savepoint = in_time(tx.begin()).await?;
        match insert(&mut savepoint, message).await {
            Ok(rows) => {
                in_time(savepoint.commit()).await?;
                written.add(message, rows);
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
    match tokio::time::timeout(STATEMENT_TIMEOUT, work).await {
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

/// SQLSTATE class 22 is "data exception", class 23 "integrity constraint violation".
fn is_bad_row_code(code: &str) -> bool {
    code.starts_with("22") || code.starts_with("23")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_migrations_have_no_carriage_returns() {
        assert_eq!(MIGRATOR.iter().count(), 3);
        for migration in MIGRATOR.iter() {
            assert!(!migration.sql.contains('\r'), "{}", migration.description);
        }
    }

    #[test]
    fn only_data_errors_blame_the_row() {
        for code in ["22P02", "22003", "22021", "22P05", "23502", "23514"] {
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
