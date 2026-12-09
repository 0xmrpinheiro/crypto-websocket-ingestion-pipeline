//! Shared library for the crypto websocket ingestion pipeline.
//!
//! This crate provides common types, deduplication, metrics and shutdown handling
//! used by both the collector and processor binaries.

mod dedup;
mod http;
mod metrics;
mod shutdown;
mod types;

pub use dedup::Deduplicator;
pub use http::router;
pub use metrics::{lag_seconds, Metrics, LAG_BUCKETS};
pub use shutdown::shutdown_signal;
pub use types::{
    AggTrade, BinanceAggTrade, BinanceKline, BinanceKlineData, BinanceOrderBook, BinanceRestTrade,
    BinanceStreamData, BinanceStreamEvent, BinanceTrade, Kline, NormalizedMessage, OrderBookUpdate,
    OrderLevel, Trade,
};
