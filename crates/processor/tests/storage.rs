//! Storage checks against a real PostgreSQL server.
//!
//! ```sh
//! TEST_DATABASE_URL=postgresql://postgres:password@localhost:5432/postgres \
//!     cargo test --locked -p crypto-processor --test storage -- --ignored
//! ```

use crypto_processor::store;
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
