use config::{Config, File, FileFormat};
use serde::Deserialize;

/// Up to ten batches wait in memory.
const MAX_BATCH_SIZE: usize = 100_000;

#[derive(Debug, Clone, Deserialize)]
pub struct ProcessorConfig {
    pub kafka_brokers: Vec<String>,
    pub kafka_topic_order_books: String,
    pub kafka_topic_trades: String,
    pub kafka_topic_dlq: String,
    pub postgres_url: String,
    pub metrics_port: u16,
    pub batch_size: usize,
    pub log_level: String,
}

impl ProcessorConfig {
    pub fn from_file(path: &str) -> Result<Self, config::ConfigError> {
        let config = Config::builder()
            .add_source(File::new(path, FileFormat::Toml))
            .add_source(
                config::Environment::with_prefix("PROCESSOR")
                    .prefix_separator("__")
                    .list_separator(",")
                    .with_list_parse_key("kafka_brokers")
                    .try_parsing(true),
            )
            .build()?;

        config.try_deserialize()
    }

    /// These would start, but never work.
    pub fn check(&self) -> anyhow::Result<()> {
        let dlq = &self.kafka_topic_dlq;
        let topics = [&self.kafka_topic_trades, &self.kafka_topic_order_books, dlq];
        anyhow::ensure!(topics.iter().all(|topic| !topic.trim().is_empty()), "a topic is empty");
        anyhow::ensure!(
            !topics[..2].contains(&dlq),
            "kafka_topic_dlq must not be a topic that is read"
        );
        let brokers = &self.kafka_brokers;
        anyhow::ensure!(
            !brokers.is_empty() && brokers.iter().all(|broker| !broker.trim().is_empty()),
            "kafka_brokers is empty"
        );
        anyhow::ensure!(
            (1..=MAX_BATCH_SIZE).contains(&self.batch_size),
            "batch_size must be 1 to {MAX_BATCH_SIZE}"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_settings_that_never_work() {
        let good = ProcessorConfig::from_file("../../config/processor.toml").unwrap();
        good.check().unwrap();
        let trades = good.kafka_topic_trades.clone();
        for (bad, message) in [
            (
                ProcessorConfig { kafka_topic_dlq: String::new(), ..good.clone() },
                "a topic is empty",
            ),
            (ProcessorConfig { kafka_topic_dlq: trades, ..good.clone() }, "kafka_topic_dlq must"),
            (
                ProcessorConfig { kafka_brokers: vec![String::new()], ..good.clone() },
                "kafka_brokers",
            ),
            (ProcessorConfig { kafka_brokers: Vec::new(), ..good.clone() }, "kafka_brokers"),
            (ProcessorConfig { batch_size: 0, ..good.clone() }, "batch_size must be"),
            (ProcessorConfig { batch_size: 1_000_000, ..good.clone() }, "batch_size must be"),
        ] {
            let error = bad.check().unwrap_err().to_string();
            assert!(error.starts_with(message), "{error}");
        }
    }
}
