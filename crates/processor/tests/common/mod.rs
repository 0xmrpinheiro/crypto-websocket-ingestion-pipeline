#![allow(dead_code)] // each test file uses a part of this

use crypto_shared::{NormalizedMessage, OrderBookUpdate, Trade};
use sqlx::postgres::PgPool;
use sqlx::AssertSqlSafe;
use std::future::Future;

/// Run `test` with the URL of a new, empty database and drop it afterwards.
pub async fn with_database<F: Future<Output = ()>>(name: &str, test: impl FnOnce(String) -> F) {
    let admin_url = std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL");
    let admin = PgPool::connect(&admin_url).await.unwrap();
    let drop_database = format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)");
    sqlx::query(AssertSqlSafe(drop_database.as_str())).execute(&admin).await.unwrap();
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {name}"))).execute(&admin).await.unwrap();

    let (server, _) = admin_url.rsplit_once('/').unwrap();
    test(format!("{server}/{name}")).await;
    sqlx::query(AssertSqlSafe(drop_database.as_str())).execute(&admin).await.unwrap();
}

pub async fn text(pool: &PgPool, query: &str) -> String {
    sqlx::query_scalar(AssertSqlSafe(query)).fetch_one(pool).await.unwrap()
}

pub async fn execute(pool: &PgPool, sql: &str) {
    sqlx::raw_sql(AssertSqlSafe(sql)).execute(pool).await.unwrap();
}

pub fn trade(symbol: &str, trade_id: u64) -> NormalizedMessage {
    NormalizedMessage::Trade(Trade {
        stream_id: "test@trade".to_string(),
        symbol: symbol.to_string(),
        trade_id,
        price: "65000.00".to_string(),
        quantity: "0.001".to_string(),
        timestamp: 1760000000000,
        is_buyer_maker: true,
        event_time: None,
    })
}

pub fn order_book(stream_id: &str, final_update_id: u64) -> NormalizedMessage {
    NormalizedMessage::OrderBook(OrderBookUpdate {
        stream_id: stream_id.to_string(),
        symbol: "TEST".to_string(),
        timestamp: 1760000000000,
        first_update_id: 1,
        final_update_id,
        bids: Vec::new(),
        asks: Vec::new(),
    })
}
