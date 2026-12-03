use prometheus::{IntCounter, Registry};

/// Prometheus metrics for the crypto ingestion pipeline.
///
/// Tracks message throughput, errors, and reconnects.
#[derive(Clone)]
pub struct Metrics {
    pub messages_processed: IntCounter,
    pub errors: IntCounter,
    pub reconnects: IntCounter,
    registry: Registry,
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

        Ok(Self { messages_processed, errors, reconnects, registry })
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
}
