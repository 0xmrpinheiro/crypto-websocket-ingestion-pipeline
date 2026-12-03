//! Shared library for the crypto websocket ingestion pipeline.
//!
//! This crate provides common types, resilience primitives, and metrics
//! used by both the collector and processor binaries.

mod circuit_breaker;
mod dedup;
mod http;
mod metrics;
mod shutdown;
mod types;

pub use circuit_breaker::{CircuitBreaker, CircuitState};
pub use dedup::Deduplicator;
pub use http::router;
pub use metrics::Metrics;
pub use shutdown::shutdown_signal;
pub use types::{
    BinanceOrderBook, BinanceStreamData, BinanceStreamEvent, BinanceTrade, NormalizedMessage,
    OrderBookUpdate, OrderLevel, Trade,
};
