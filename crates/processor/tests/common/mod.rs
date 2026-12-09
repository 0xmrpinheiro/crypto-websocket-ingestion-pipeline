#![allow(dead_code)] // each test file uses a part of this

use crypto_shared::{AggTrade, Kline, NormalizedMessage, OrderBookUpdate, Trade};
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

pub fn agg_trade(symbol: &str, agg_trade_id: u64) -> NormalizedMessage {
    NormalizedMessage::AggTrade(AggTrade {
        stream_id: "test@aggTrade".to_string(),
        symbol: symbol.to_string(),
        agg_trade_id,
        price: "65000.00".to_string(),
        quantity: "0.003".to_string(),
        first_trade_id: 7,
        last_trade_id: 9,
        timestamp: 1760000000000,
        is_buyer_maker: true,
        event_time: 1760000000001,
    })
}

/// A one-minute candle with `trade_count` trades, numbered from 424200.
pub fn kline(symbol: &str, open_time: i64, trade_count: u64, is_closed: bool) -> NormalizedMessage {
    let (first_trade_id, last_trade_id) = match trade_count {
        0 => (-1, -1),
        count => (424200, 424199 + count as i64),
    };
    NormalizedMessage::Kline(Kline {
        stream_id: "test@kline_1m".to_string(),
        symbol: symbol.to_string(),
        interval: "1m".to_string(),
        open_time,
        close_time: open_time + 59_999,
        open: "64990.00".to_string(),
        high: "65010.00".to_string(),
        low: "64980.00".to_string(),
        close: "65000.00".to_string(),
        volume: "1.250".to_string(),
        quote_volume: "81243.75".to_string(),
        taker_buy_volume: "0.600".to_string(),
        taker_buy_quote_volume: "38999.40".to_string(),
        trade_count,
        first_trade_id,
        last_trade_id,
        is_closed,
        event_time: open_time + 60_000,
    })
}
