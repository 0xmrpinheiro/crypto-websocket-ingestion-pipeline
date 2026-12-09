//! Storage checks against a real PostgreSQL server.
//!
//! ```sh
//! TEST_DATABASE_URL=postgresql://postgres:password@localhost:5432/postgres \
//!     cargo test --locked -p crypto-processor -- --ignored
//! ```

mod common;

use common::{agg_trade, execute, kline, order_book, text, trade, with_database};
use crypto_processor::store;
use sqlx::postgres::PgPool;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const INIT: &str = include_str!("../../../migrations/20240101000000_init.sql");

/// A database made by the old Compose set-up (the init script only), which holds
/// the same trade and order book three times.
#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn upgrades_a_database_with_duplicate_rows() {
    with_database("storage_test_upgrade", |url| async move {
        let old = PgPool::connect(&url).await.unwrap();
        sqlx::raw_sql(INIT).execute(&old).await.unwrap();
        sqlx::raw_sql(
            r#"
            INSERT INTO trades (stream_id, symbol, trade_id, price, quantity, quote_quantity,
                                timestamp, is_buyer_maker, created_at)
            SELECT 'btcusdt@trade', 'BTCUSDT', 424242, '65000.00', '0.001', '65',
                   1760000000123, true, TIMESTAMPTZ '2026-01-01' + n * interval '1 day'
            FROM generate_series(1, 3) AS n;
            INSERT INTO order_books (stream_id, symbol, timestamp, first_update_id,
                                     final_update_id, bids, asks, created_at)
            SELECT 'btcusdt@depth@100ms', 'BTCUSDT', 1760000000123, 400, 402, '[]', '[]',
                   TIMESTAMPTZ '2026-01-01' + n * interval '1 day'
            FROM generate_series(1, 3) AS n;
            -- Not a copy: only the first update id is the same.
            INSERT INTO order_books (stream_id, symbol, timestamp, first_update_id,
                                     final_update_id, bids, asks)
            VALUES ('btcusdt@depth@100ms', 'BTCUSDT', 1760000000123, 400, 403, '[]', '[]');
            "#,
        )
        .execute(&old)
        .await
        .unwrap();

        let pool = store::connect(&url).await.unwrap();

        let trade = "SELECT concat_ws('|', count(*), min(created_at::date), min(price),
                                      min(quote_quantity), pg_typeof(min(price)),
                                      min(event_time AT TIME ZONE 'UTC')) FROM trades";
        assert_eq!(
            text(&pool, trade).await,
            "1|2026-01-02|65000.00|65|numeric|2025-10-09 08:53:20.123"
        );
        let books = "SELECT concat_ws('|', count(*), min(created_at::date)) FROM order_books
                     WHERE final_update_id = 402";
        assert_eq!(text(&pool, books).await, "1|2026-01-02");
        let other = "SELECT concat_ws('|', count(*), min(event_time AT TIME ZONE 'UTC'))
                     FROM order_books WHERE final_update_id = 403";
        assert_eq!(text(&pool, other).await, "1|2025-10-09 08:53:20.123");
        let dlq = "SELECT coalesce(to_regclass('dead_letter_queue')::text, 'gone')";
        assert_eq!(text(&pool, dlq).await, "gone");

        // Starting again changes nothing.
        store::connect(&url).await.unwrap();
        assert_eq!(text(&pool, books).await, "1|2026-01-02");
        pool.close().await;
        old.close().await;
    })
    .await;
}

const OLD_TRADE: &str = "INSERT INTO trades (stream_id, symbol, trade_id, price, quantity,
    quote_quantity, timestamp, is_buyer_maker, created_at)";

/// Old values that cannot be converted are kept, unchanged, in their own table.
#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn the_upgrade_sets_bad_rows_aside() {
    with_database("storage_test_set_aside", |url| async move {
        let old = PgPool::connect(&url).await.unwrap();
        execute(&old, INIT).await;
        let rows = format!(
            "{OLD_TRADE} VALUES
                -- The oldest copy of trade 1 is bad, so the next one must stay.
                ('s', 'S', 1, '', '1', '1', 1, true, '2026-01-01'),
                ('s', 'S', 1, '5.5', '2', '11', 1760000000000, true, '2026-01-02'),
                ('s', 'S', 2, 'abc', '1', '1', 1, true, now()),
                ('s', 'S', 3, '1,5', '1', '1', 1, true, now()),
                ('s', 'S', 4, 'NaN', '1', 'NaN', 1, true, now()),
                ('s', 'S', 5, '1', 'Infinity', '1', 1, true, now()),
                ('s', 'S', 6, '1', '1', 'x', 1, true, now()),
                ('s', 'S', 7, repeat('9', 140000), '1', '1', 1, true, now()),
                ('s', 'S', 8, '1', '1', '1', 9223372036854775807, true, now()),
                ('s', 'S', 9, '1', '1', '1', -9223372036854775808, true, now()),
                ('s', 'S', 10, '1', '1', '1', 9224318015999000, true, now()),
                ('s', 'S', 11, '1', '1', '1', -210866803200000, true, now()),
                (repeat('s', 201), 'S', 12, '1', '1', '1', 1, true, now());
            INSERT INTO order_books (stream_id, symbol, timestamp, first_update_id,
                                     final_update_id, bids, asks)
            SELECT CASE n WHEN 1 THEN long ELSE 's' END, 'S',
                   CASE n WHEN 2 THEN 9223372036854775807 ELSE 1 END, n, n, '[]', '[]'
            FROM generate_series(1, 3) AS n,
                 (SELECT string_agg(md5(i::text), '') AS long
                  FROM generate_series(1, 200) AS i) AS texts;"
        );
        execute(&old, &rows).await;

        let pool = store::connect(&url).await.unwrap();

        let kept = "SELECT string_agg(concat(trade_id, ':', price), ' ' ORDER BY trade_id)
                    FROM trades";
        assert_eq!(text(&pool, kept).await, "1:5.5 10:1 11:1");
        let aside = "SELECT string_agg(concat(trade_id, ':', left(price, 9)), ' '
                                       ORDER BY trade_id) FROM trades_set_aside";
        assert_eq!(
            text(&pool, aside).await,
            "1: 2:abc 3:1,5 4:NaN 5:1 6:1 7:999999999 8:1 9:1 12:1"
        );
        let books = "SELECT concat_ws(' aside ',
            (SELECT string_agg(final_update_id::text, ',') FROM order_books),
            (SELECT string_agg(final_update_id::text, ',' ORDER BY final_update_id)
             FROM order_books_set_aside))";
        assert_eq!(text(&pool, books).await, "3 aside 1,2");
        pool.close().await;
        old.close().await;
    })
    .await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn a_failed_upgrade_changes_nothing() {
    with_database("storage_test_failed_upgrade", |url| async move {
        let old = PgPool::connect(&url).await.unwrap();
        execute(&old, INIT).await;
        let rows = format!(
            "{OLD_TRADE} SELECT 's', 'S', 1, '5.5', '2', '11', 1, true, now()
             FROM generate_series(1, 3);
             {OLD_TRADE} VALUES ('s', 'S', 2, 'abc', '1', '1', 1, true, now());
             CREATE VIEW prices AS SELECT price FROM trades;"
        );
        execute(&old, &rows).await;

        // The view does not allow the column to change its type.
        assert!(store::connect(&url).await.is_err());
        let state = "SELECT concat_ws('|', count(*), count(*) FILTER (WHERE price = 'abc'),
                                      to_regclass('trades_set_aside')) FROM trades";
        assert_eq!(text(&old, state).await, "4|1");

        execute(&old, "DROP VIEW prices").await;
        store::connect(&url).await.unwrap().close().await;
        let state = "SELECT concat_ws('|', count(*), (SELECT count(*) FROM trades_set_aside))
                     FROM trades";
        assert_eq!(text(&old, state).await, "1|1");
        old.close().await;
    })
    .await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn a_name_too_long_for_the_index_is_a_bad_row() {
    with_database("storage_test_long_name", |url| async move {
        let pool = store::connect(&url).await.unwrap();
        // PostgreSQL compresses text that repeats, so this does not.
        let long: String =
            text(&pool, "SELECT string_agg(md5(n::text), '') FROM generate_series(1, 300) AS n")
                .await;
        let messages = [trade(&long, 1), trade("GOOD", 1), order_book(&long, 1)];

        let written = store::write(&pool, &messages.iter().collect::<Vec<_>>()).await.unwrap();

        assert_eq!((written.trades, written.order_books), (1, 0));
        let rejected: Vec<_> = written.rejected.iter().map(|(index, _)| *index).collect();
        assert_eq!(rejected, [0, 2]);
        pool.close().await;
    })
    .await;
}

/// In the one-by-one path too, only bad rows are given up.
#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn other_errors_next_to_a_bad_row_can_be_retried() {
    with_database("storage_test_other_errors", |url| async move {
        let pool = store::connect(&url).await.unwrap();
        let trigger = "CREATE FUNCTION disk_full() RETURNS trigger LANGUAGE plpgsql AS
                $$ BEGIN RAISE EXCEPTION USING ERRCODE = '53100'; END $$;
            CREATE TRIGGER full_disk BEFORE INSERT ON trades FOR EACH ROW
                WHEN (NEW.symbol = 'FULL') EXECUTE FUNCTION disk_full();";
        execute(&pool, trigger).await;
        let messages = [trade("NUL\0", 1), trade("GOOD", 2), trade("FULL", 3)];
        let messages = messages.iter().collect::<Vec<_>>();

        assert!(store::write(&pool, &messages).await.is_err());
        assert_eq!(text(&pool, "SELECT count(*)::text FROM trades").await, "0");

        execute(&pool, "DROP TRIGGER full_disk ON trades").await;
        let written = store::write(&pool, &messages).await.unwrap();
        assert_eq!((written.trades, written.rejected.len()), (2, 1));
        pool.close().await;
    })
    .await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn a_failed_commit_is_an_error() {
    with_database("storage_test_commit", |url| async move {
        let pool = store::connect(&url).await.unwrap();
        let trigger = "CREATE FUNCTION conflict() RETURNS trigger LANGUAGE plpgsql AS
                $$ BEGIN RAISE EXCEPTION USING ERRCODE = '40001'; END $$;
            CREATE CONSTRAINT TRIGGER at_commit AFTER INSERT ON trades
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION conflict();";
        execute(&pool, trigger).await;

        assert!(store::write(&pool, &[&trade("GOOD", 1)]).await.is_err());

        execute(&pool, "DROP TRIGGER at_commit ON trades").await;
        assert_eq!(store::write(&pool, &[&trade("GOOD", 1)]).await.unwrap().trades, 1);
        pool.close().await;
    })
    .await;
}

/// A way to PostgreSQL that goes silent when `word` is sent while `armed` is set. Then
/// neither side hears anything more from the other. Returns the URL to connect to.
async fn silent_proxy(url: &str, word: &'static str, armed: Arc<AtomicBool>) -> String {
    let (login, rest) = url.rsplit_once('@').unwrap();
    let (server, database) = rest.split_once('/').unwrap();
    let server = server.to_string();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let proxy = format!("{login}@{}/{database}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            let (mut from_client, mut to_client) = client.into_split();
            let server = TcpStream::connect(&server).await.unwrap();
            let (mut from_server, mut to_server) = server.into_split();
            let silent = Arc::new(AtomicBool::new(false));
            let (armed, stop) = (armed.clone(), silent.clone());
            tokio::spawn(async move {
                let mut data = vec![0; 65536];
                while let Ok(length @ 1..) = from_server.read(&mut data).await {
                    if silent.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_secs(300)).await;
                    }
                    if to_client.write_all(&data[..length]).await.is_err() {
                        return;
                    }
                }
                if silent.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_secs(300)).await;
                }
            });
            tokio::spawn(async move {
                let mut data = vec![0; 65536];
                while let Ok(length @ 1..) = from_client.read(&mut data).await {
                    let sent = String::from_utf8_lossy(&data[..length]).into_owned();
                    if sent.contains(word) && armed.load(Ordering::SeqCst) {
                        stop.store(true, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_secs(300)).await;
                    }
                    if to_server.write_all(&data[..length]).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    proxy
}

async fn recovers_from_a_silent_connection(database: &str, word: &'static str) {
    with_database(database, |url| async move {
        let armed = Arc::new(AtomicBool::new(false));
        let pool = store::connect(&silent_proxy(&url, word, armed.clone()).await).await.unwrap();
        let messages = [trade("GOOD", 1), order_book("test@depth", 9)];
        let messages = messages.iter().collect::<Vec<_>>();

        armed.store(true, Ordering::SeqCst);
        let first = timeout(Duration::from_secs(45), store::write(&pool, &messages));
        assert!(first.await.expect("write must give up").is_err());
        assert_eq!(pool.size(), 0, "the dead connection must be closed");

        armed.store(false, Ordering::SeqCst);
        let again = timeout(Duration::from_secs(25), store::write(&pool, &messages));
        let written = again.await.expect("the dead transaction must not block").unwrap();
        assert_eq!((written.trades, written.order_books), (1, 1));
        pool.close().await;
    })
    .await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn recovers_when_the_connection_goes_silent_at_begin() {
    recovers_from_a_silent_connection("storage_test_silent_begin", "BEGIN").await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn recovers_when_the_connection_goes_silent_at_commit() {
    recovers_from_a_silent_connection("storage_test_silent_commit", "COMMIT").await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn the_server_limits_statements_and_idle_transactions() {
    with_database("storage_test_limits", |url| async move {
        let pool = store::connect(&url).await.unwrap();
        for limit in ["statement_timeout", "idle_in_transaction_session_timeout"] {
            assert_eq!(text(&pool, &format!("SHOW {limit}")).await, "20s", "{limit}");
        }
        pool.close().await;
    })
    .await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn a_bad_row_does_not_affect_the_others() {
    with_database("storage_test_bad_row", |url| async move {
        let pool = store::connect(&url).await.unwrap();
        // PostgreSQL text cannot hold a NUL character (SQLSTATE 22021).
        let messages =
            [trade("GOOD", 1), trade("NUL\0", 2), trade("GOOD", 3), order_book("test@depth", 9)];

        let written = store::write(&pool, &messages.iter().collect::<Vec<_>>()).await.unwrap();

        assert_eq!((written.trades, written.order_books), (2, 1));
        assert_eq!(written.rejected.len(), 1);
        assert_eq!(written.rejected[0].0, 1);
        assert_eq!(written.stored, [0, 2, 3]);
        assert!(written.rejected[0].1.contains("invalid byte sequence"), "{written:?}");
        let ids = "SELECT string_agg(trade_id::text, ',' ORDER BY trade_id) FROM trades";
        assert_eq!(text(&pool, ids).await, "1,3");
        pool.close().await;
    })
    .await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn writing_twice_stores_once() {
    with_database("storage_test_twice", |url| async move {
        let pool = store::connect(&url).await.unwrap();
        let messages = [trade("GOOD", 1), trade("GOOD", 1), order_book("test@depth", 9)];
        let messages = messages.iter().collect::<Vec<_>>();

        let first = store::write(&pool, &messages).await.unwrap();
        assert_eq!((first.trades, first.order_books), (1, 1));
        // The store lag is measured for these only.
        assert_eq!(first.stored, [0, 2]);
        assert_eq!(store::write(&pool, &messages).await.unwrap(), store::Written::default());
        pool.close().await;
    })
    .await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn stores_aggregate_trades_and_klines_once() {
    with_database("storage_test_new_kinds", |url| async move {
        let pool = store::connect(&url).await.unwrap();
        let minute = 1759999980000;
        let messages = [
            agg_trade("GOOD", 1),
            agg_trade("GOOD", 1),
            agg_trade("GOOD", 2),
            kline("GOOD", minute, 43, true),
            kline("GOOD", minute, 43, true),
            // A minute without trades.
            kline("GOOD", minute + 60_000, 0, true),
        ];
        let messages = messages.iter().collect::<Vec<_>>();

        let first = store::write(&pool, &messages).await.unwrap();
        assert_eq!((first.agg_trades, first.klines, first.rows()), (2, 2, 4));
        assert_eq!(first.stored, [0, 2, 3, 5]);
        assert_eq!(store::write(&pool, &messages).await.unwrap(), store::Written::default());

        let agg_trades = "SELECT string_agg(concat_ws('|', symbol, agg_trade_id, price, quantity,
                              first_trade_id, last_trade_id, pg_typeof(price), is_buyer_maker,
                              event_time AT TIME ZONE 'UTC'), ',' ORDER BY agg_trade_id)
                          FROM agg_trades";
        let rest = "65000.00|0.003|7|9|numeric|t|2025-10-09 08:53:20";
        assert_eq!(text(&pool, agg_trades).await, format!("GOOD|1|{rest},GOOD|2|{rest}"));
        let klines = r#"SELECT string_agg(concat_ws('|', "interval", event_time AT TIME ZONE 'UTC',
                            close_time - open_time, open, high, low, close, volume, quote_volume,
                            taker_buy_volume, taker_buy_quote_volume, trade_count,
                            first_trade_id, last_trade_id), ',' ORDER BY open_time)
                        FROM klines"#;
        let prices = "59999|64990.00|65010.00|64980.00|65000.00|1.250|81243.75|0.600|38999.40";
        let stored = [
            format!("1m|2025-10-09 08:53:00|{prices}|43|424200|424242"),
            format!("1m|2025-10-09 08:54:00|{prices}|0|-1|-1"),
        ];
        assert_eq!(text(&pool, klines).await, stored.join(","));
        pool.close().await;
    })
    .await;
}

/// A connection that dies in the middle of a batch is not the rows' fault.
#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn a_lost_connection_is_an_error_that_can_be_retried() {
    with_database("storage_test_lost", |url| async move {
        let pool = store::connect(&url).await.unwrap();
        let other = PgPool::connect(&url).await.unwrap();
        let mut lock = other.begin().await.unwrap();
        sqlx::query("LOCK TABLE trades IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await
            .unwrap();

        let writer = tokio::spawn({
            let pool = pool.clone();
            async move { store::write(&pool, &[&order_book("test@depth", 9), &trade("GOOD", 1)]).await }
        });
        let kill = "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
                    WHERE wait_event_type = 'Lock' AND query LIKE '%INSERT INTO trades%'
                      AND datname = current_database() AND pid <> pg_backend_pid()";
        let mut killed = 0i64;
        while killed == 0 && !writer.is_finished() {
            killed = sqlx::query_scalar(kill).fetch_one(&other).await.unwrap();
        }
        assert!(writer.await.unwrap().is_err());
        lock.rollback().await.unwrap();

        let written = store::write(&pool, &[&order_book("test@depth", 9), &trade("GOOD", 1)]).await.unwrap();
        assert_eq!((written.trades, written.order_books, written.rejected.len()), (1, 1, 0));
        pool.close().await;
        other.close().await;
    })
    .await;
}
