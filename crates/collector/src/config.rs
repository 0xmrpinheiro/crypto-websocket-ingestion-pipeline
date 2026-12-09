use config::{Config, File, FileFormat};
use serde::Deserialize;
use std::path::PathBuf;

/// One day.
const MAX_DELAY_MS: u64 = 86_400_000;

#[derive(Debug, Clone, Deserialize)]
pub struct CollectorConfig {
    pub kafka_brokers: Vec<String>,
    pub kafka_topic_order_books: String,
    pub kafka_topic_trades: String,
    /// Optional, so that settings files of earlier versions still work.
    #[serde(default = "default_agg_trades_topic")]
    pub kafka_topic_agg_trades: String,
    #[serde(default = "default_klines_topic")]
    pub kafka_topic_klines: String,
    pub binance_base_url: String,
    pub symbols: Vec<String>,
    /// Stream kinds read for every symbol: `trade`, `aggTrade`, `depth`, `depth@100ms`
    /// or `kline_1m`.
    #[serde(default = "default_streams")]
    pub streams: Vec<String>,
    pub reconnect_base_delay_ms: u64,
    pub reconnect_max_delay_ms: u64,
    /// A connection on which nothing arrives for this long is replaced.
    #[serde(default = "default_stale_after_ms")]
    pub stale_after_ms: u64,
    pub metrics_port: u16,
    pub log_level: String,
    /// PEM file with extra certificates to trust for `wss://` and `https://`. Optional.
    #[serde(default)]
    pub tls_ca_file: Option<PathBuf>,
    /// Fetch the trades of each hole in the trade ids over REST. Off by default.
    #[serde(default)]
    pub backfill_trades: bool,
    /// Binance's REST API, which `backfill_trades` uses.
    #[serde(default = "default_rest_url")]
    pub binance_rest_url: String,
}

fn default_agg_trades_topic() -> String {
    "crypto.agg_trades".to_string()
}

fn default_klines_topic() -> String {
    "crypto.klines".to_string()
}

fn default_streams() -> Vec<String> {
    vec!["depth@100ms".to_string(), "trade".to_string()]
}

fn default_rest_url() -> String {
    "https://api.binance.com".to_string()
}

fn default_stale_after_ms() -> u64 {
    60_000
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
                    .with_list_parse_key("streams")
                    .try_parsing(true),
            )
            .build()?;

        config.try_deserialize()
    }

    /// Zero would mean reconnecting without a pause, or never connecting.
    pub fn check(&self) -> anyhow::Result<()> {
        for (name, value) in [
            ("reconnect_base_delay_ms", self.reconnect_base_delay_ms),
            ("reconnect_max_delay_ms", self.reconnect_max_delay_ms),
            ("stale_after_ms", self.stale_after_ms),
        ] {
            anyhow::ensure!(value > 0, "{name} must be greater than 0");
            anyhow::ensure!(value <= MAX_DELAY_MS, "{name} must be at most {MAX_DELAY_MS}");
        }
        let topics = [
            &self.kafka_topic_order_books,
            &self.kafka_topic_trades,
            &self.kafka_topic_agg_trades,
            &self.kafka_topic_klines,
        ];
        for topic in topics {
            anyhow::ensure!(!topic.trim().is_empty(), "a topic is empty");
        }
        let brokers = &self.kafka_brokers;
        anyhow::ensure!(
            !brokers.is_empty() && brokers.iter().all(|broker| !broker.trim().is_empty()),
            "kafka_brokers is empty"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_settings_that_never_work() {
        let good = CollectorConfig::from_file("../../config/collector.toml").unwrap();
        assert!(good.check().is_ok());
        assert_eq!(good.streams, default_streams());
        assert!(!good.backfill_trades);
        assert_eq!(good.binance_rest_url, default_rest_url());
        for bad in [
            CollectorConfig { reconnect_base_delay_ms: 0, ..good.clone() },
            CollectorConfig { reconnect_max_delay_ms: 0, ..good.clone() },
            CollectorConfig { stale_after_ms: 0, ..good.clone() },
        ] {
            assert!(bad.check().unwrap_err().to_string().ends_with("must be greater than 0"));
        }
        for bad in [
            CollectorConfig { reconnect_max_delay_ms: u64::MAX, ..good.clone() },
            CollectorConfig { kafka_topic_trades: " ".into(), ..good.clone() },
            CollectorConfig { kafka_topic_agg_trades: String::new(), ..good.clone() },
            CollectorConfig { kafka_topic_klines: " ".into(), ..good.clone() },
            CollectorConfig { kafka_brokers: vec![String::new()], ..good.clone() },
            CollectorConfig { kafka_brokers: Vec::new(), ..good.clone() },
        ] {
            assert!(bad.check().is_err());
        }
    }

    #[test]
    fn settings_of_earlier_versions_still_work() {
        let file = std::fs::read_to_string("../../config/collector.toml").unwrap();
        let new_topics = |line: &&str| line.contains("_agg_trades") || line.contains("_klines");
        let old: Vec<&str> = file.lines().filter(|line| !new_topics(line)).collect();
        assert_eq!(file.lines().filter(new_topics).count(), 2);
        let old = File::from_str(&old.join("\n"), FileFormat::Toml);
        let config = Config::builder().add_source(old).build().unwrap();
        let config: CollectorConfig = config.try_deserialize().unwrap();
        assert_eq!(config.kafka_topic_agg_trades, "crypto.agg_trades");
        assert_eq!(config.kafka_topic_klines, "crypto.klines");
    }
}
