//! Storage checks against a real PostgreSQL server.
//!
//! ```sh
//! TEST_DATABASE_URL=postgresql://postgres:password@localhost:5432/postgres \
//!     cargo test --locked -p crypto-processor --test storage -- --ignored
//! ```

mod common;

use common::{order_book, text, trade, with_database};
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
        let books = "SELECT concat_ws('|', count(*), min(created_at::date)) FROM order_books";
        assert_eq!(text(&pool, books).await, "1|2026-01-02");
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
        assert_eq!(store::write(&pool, &messages).await.unwrap(), store::Written::default());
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
