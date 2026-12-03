use prometheus::{IntCounter, Registry};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Prometheus metrics for the crypto ingestion pipeline.
///
/// Tracks message throughput, errors, and reconnects.
#[derive(Clone)]
pub struct Metrics {
    pub messages_processed: IntCounter,
    pub errors: IntCounter,
    pub reconnects: IntCounter,
    registry: Registry,
    unstored_since: Arc<Mutex<Option<Instant>>>,
}

impl Metrics {
    pub fn new() -> Result<Self, prometheus::Error> {
        let messages_processed =
            IntCounter::new("messages_processed_total", "Total messages processed")?;
        let errors = IntCounter::new("errors_total", "Total errors")?;
        let reconnects = IntCounter::new("reconnect_count", "Reconnect attempts")?;

        let registry = Registry::new();
        registry.register(Box::new(messages_processed.clone()))?;
        registry.register(Box::new(errors.clone()))?;
        registry.register(Box::new(reconnects.clone()))?;

        let unstored_since = Arc::default();
        Ok(Self { messages_processed, errors, reconnects, registry, unstored_since })
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new().expect("Failed to create Metrics")
    }
}

impl Metrics {
    pub fn increment_messages(&self) {
        self.messages_processed.inc();
    }

    pub fn increment_errors(&self) {
        self.errors.inc();
    }

    pub fn increment_reconnects(&self) {
        self.reconnects.inc();
    }

    /// Note that the oldest unstored message arrived at this time, or that there is none.
    pub fn set_unstored_since(&self, since: Option<Instant>) {
        *self.unstored_since.lock().unwrap() = since;
    }

    /// How long the oldest unstored message has been waiting.
    pub fn unstored_for(&self) -> Duration {
        self.unstored_since.lock().unwrap().map_or(Duration::ZERO, |since| since.elapsed())
    }
}
