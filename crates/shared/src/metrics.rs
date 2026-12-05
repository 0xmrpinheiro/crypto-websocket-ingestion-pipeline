use prometheus::{HistogramOpts, HistogramVec, IntCounter, IntCounterVec, Opts, Registry};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Upper bounds, in seconds, of the buckets of the lag histograms.
pub const LAG_BUCKETS: [f64; 15] =
    [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0, 3600.0];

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

    /// Register a counter with labels.
    pub fn counter_vec(
        &self,
        name: &str,
        help: &str,
        labels: &[&str],
    ) -> Result<IntCounterVec, prometheus::Error> {
        let counter = IntCounterVec::new(Opts::new(name, help), labels)?;
        self.registry.register(Box::new(counter.clone()))?;
        Ok(counter)
    }

    /// Register a histogram of delays in seconds, with the label `kind`.
    pub fn lag_histogram(&self, name: &str, help: &str) -> Result<HistogramVec, prometheus::Error> {
        let opts = HistogramOpts::new(name, help).buckets(LAG_BUCKETS.to_vec());
        let histogram = HistogramVec::new(opts, &["kind"])?;
        self.registry.register(Box::new(histogram.clone()))?;
        Ok(histogram)
    }
}

/// Seconds from `event_ms` (milliseconds since 1970, the exchange's clock) to `now`
/// (this machine's clock). 0 when the event seems to come from the future, which
/// happens when the two clocks differ.
pub fn lag_seconds(event_ms: i64, now: SystemTime) -> f64 {
    let now_ms = now.duration_since(UNIX_EPOCH).map_or(0, |since| since.as_millis());
    let now_ms = i64::try_from(now_ms).unwrap_or(i64::MAX);
    now_ms.saturating_sub(event_ms).max(0) as f64 / 1000.0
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lag_is_measured_in_seconds_and_never_negative() {
        let now = UNIX_EPOCH + Duration::from_millis(10_000);
        assert_eq!(lag_seconds(8_750, now), 1.25);
        assert_eq!(lag_seconds(10_000, now), 0.0);
        assert_eq!(lag_seconds(12_000, now), 0.0);
        assert_eq!(lag_seconds(i64::MIN, now), i64::MAX as f64 / 1000.0);
    }

    #[test]
    fn extra_metrics_appear_in_the_registry() {
        let metrics = Metrics::new().unwrap();
        let lag = metrics.lag_histogram("test_lag_seconds", "Test").unwrap();
        lag.with_label_values(&["trade"]).observe(0.02);
        let gaps = metrics.counter_vec("test_gaps_total", "Test", &["symbol"]).unwrap();
        gaps.with_label_values(&["BTCUSDT"]).inc();

        let text = prometheus::TextEncoder::new().encode_to_string(&metrics.registry().gather());
        let text = text.unwrap();
        assert!(
            text.contains(
                "test_lag_seconds_bucket{kind=\"trade\",le=\"0.025\"} 1
"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "test_lag_seconds_bucket{kind=\"trade\",le=\"0.01\"} 0
"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "test_gaps_total{symbol=\"BTCUSDT\"} 1
"
            ),
            "{text}"
        );
        assert!(metrics.counter_vec("test_gaps_total", "Again", &["symbol"]).is_err());
    }
}
