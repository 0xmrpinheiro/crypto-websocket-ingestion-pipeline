use config::{Config, File, FileFormat};
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Debug, Clone, Deserialize)]
pub struct CollectorConfig {
    pub kafka_brokers: Vec<String>,
    pub kafka_topic_order_books: String,
    pub kafka_topic_trades: String,
    pub binance_base_url: String,
    pub symbols: Vec<String>,
    pub reconnect_base_delay_ms: u64,
    pub reconnect_max_delay_ms: u64,
    pub metrics_port: u16,
    pub log_level: String,
    /// PEM file with extra certificates to trust for `wss://`. Optional.
    #[serde(default)]
    pub tls_ca_file: Option<PathBuf>,
}

impl Default for CollectorConfig {
    fn default() -> Self {
        Self {
            kafka_brokers: vec!["localhost:9092".to_string()],
            kafka_topic_order_books: "crypto.order_books".to_string(),
            kafka_topic_trades: "crypto.trades".to_string(),
            binance_base_url: "wss://stream.binance.com:443".to_string(),
            symbols: vec!["btcusdt".to_string(), "ethusdt".to_string()],
            reconnect_base_delay_ms: 1000,
            reconnect_max_delay_ms: 30000,
            metrics_port: 9090,
            log_level: "info".to_string(),
            tls_ca_file: None,
        }
    }
}

impl CollectorConfig {
    pub fn from_file(path: &str) -> Result<Self, config::ConfigError> {
        let config = Config::builder()
            .add_source(File::new(path, FileFormat::Toml))
            .add_source(
                config::Environment::with_prefix("COLLECTOR")
                    .prefix_separator("__")
                    .list_separator(",")
                    .with_list_parse_key("kafka_brokers")
                    .with_list_parse_key("symbols")
                    .try_parsing(true),
            )
            .build()?;

        config.try_deserialize()
    }
}
