//! Storage checks against a real PostgreSQL server.
//!
//! ```sh
//! TEST_DATABASE_URL=postgresql://postgres:password@localhost:5432/postgres \
//!     cargo test --locked -p crypto-processor --test storage -- --ignored
//! ```

use crypto_processor::store;
use crypto_shared::{NormalizedMessage, OrderBookUpdate, Trade};
use sqlx::postgres::PgPool;
use std::future::Future;

const INIT: &str = include_str!("../../../migrations/20240101000000_init.sql");

/// Run `test` with the URL of a new, empty database and drop it afterwards.
async fn with_database<F: Future<Output = ()>>(name: &str, test: impl FnOnce(String) -> F) {
    let admin_url = std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL");
    let admin = PgPool::connect(&admin_url).await.unwrap();
    let drop_database = format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)");
    sqlx::query(&drop_database).execute(&admin).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}")).execute(&admin).await.unwrap();

    let (server, _) = admin_url.rsplit_once('/').unwrap();
    test(format!("{server}/{name}")).await;
    sqlx::query(&drop_database).execute(&admin).await.unwrap();
}

async fn text(pool: &PgPool, query: &str) -> String {
    sqlx::query_scalar(query).fetch_one(pool).await.unwrap()
}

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

fn trade(symbol: &str, trade_id: u64) -> NormalizedMessage {
    NormalizedMessage::Trade(Trade {
        stream_id: "test@trade".to_string(),
        symbol: symbol.to_string(),
        trade_id,
        price: "65000.00".to_string(),
        quantity: "0.001".to_string(),
        timestamp: 1760000000000,
        is_buyer_maker: true,
    })
}

fn order_book(final_update_id: u64) -> NormalizedMessage {
    NormalizedMessage::OrderBook(OrderBookUpdate {
        stream_id: "test@depth@100ms".to_string(),
        symbol: "TEST".to_string(),
        timestamp: 1760000000000,
        first_update_id: 1,
        final_update_id,
        bids: Vec::new(),
        asks: Vec::new(),
    })
}

#[tokio::test]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn a_bad_row_does_not_affect_the_others() {
    with_database("storage_test_bad_row", |url| async move {
        let pool = store::connect(&url).await.unwrap();
        // PostgreSQL text cannot hold a NUL character (SQLSTATE 22021).
        let messages = [trade("GOOD", 1), trade("NUL\0", 2), trade("GOOD", 3), order_book(9)];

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
        let messages = [trade("GOOD", 1), trade("GOOD", 1), order_book(9)];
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
            async move { store::write(&pool, &[&order_book(9), &trade("GOOD", 1)]).await }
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

        let written = store::write(&pool, &[&order_book(9), &trade("GOOD", 1)]).await.unwrap();
        assert_eq!((written.trades, written.order_books, written.rejected.len()), (1, 1, 0));
        pool.close().await;
        other.close().await;
    })
    .await;
}
