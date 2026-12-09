use crypto_shared::{Deduplicator, Metrics};
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::DeliveryResult;
use rdkafka::producer::{BaseRecord, Producer, ProducerContext, ThreadedProducer};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;
use tracing::warn;

/// How long a full local queue may hold up reading before a message is dropped.
const QUEUE_FULL_TIMEOUT: Duration = Duration::from_secs(5);

/// Learns from Kafka what happened to each message.
struct Deliveries {
    deduplicator: Deduplicator,
    metrics: Metrics,
    failed: AtomicU64,
}

impl Deliveries {
    /// Only a confirmed message counts as seen. One that failed is accepted again
    /// when the exchange resends it.
    fn finished(&self, id: String, error: Option<&KafkaError>) {
        match error {
            None => self.deduplicator.mark_seen(id),
            Some(_) => self.count_failure(),
        }
    }

    fn count_failure(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
        self.metrics.increment_errors();
    }
}

impl ClientContext for Deliveries {}

impl ProducerContext for Deliveries {
    type DeliveryOpaque = Box<String>;

    fn delivery(&self, result: &DeliveryResult<'_>, id: Box<String>) {
        self.finished(*id, result.as_ref().err().map(|(error, _)| error));
    }
}

/// Sends messages to Kafka without waiting for each confirmation.
pub struct Publisher {
    producer: ThreadedProducer<Deliveries>,
}

impl Publisher {
    pub fn new(brokers: &str, metrics: Metrics) -> KafkaResult<Self> {
        let deliveries = Deliveries {
            deduplicator: Deduplicator::new(100_000, Duration::from_secs(300)),
            metrics,
            failed: AtomicU64::new(0),
        };
        let producer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("message.timeout.ms", "30000")
            .set("enable.idempotence", "true")
            // LZ4 is in every librdkafka build. Snappy is not: built with MSVC on
            // Windows, librdkafka leaves it out and refuses this setting.
            .set("compression.codec", "lz4")
            .set("batch.size", "10000")
            .create_with_context(deliveries)?;
        Ok(Self { producer })
    }

    /// Whether Kafka has already confirmed the message with this id.
    pub fn confirmed(&self, id: &str) -> bool {
        self.producer.context().deduplicator.seen(id)
    }

    pub async fn send(&self, topic: &str, key: &str, payload: &str, id: String) {
        let deadline = Instant::now() + QUEUE_FULL_TIMEOUT;
        let mut record = BaseRecord::with_opaque_to(topic, Box::new(id)).key(key).payload(payload);
        while let Err((error, unsent)) = self.producer.send(record) {
            let full = error.rdkafka_error_code() == Some(RDKafkaErrorCode::QueueFull);
            if !full || Instant::now() >= deadline {
                warn!("Cannot queue a message for Kafka: {}", error);
                self.producer.context().count_failure();
                return;
            }
            record = unsent;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Messages that could not be delivered since the last call.
    pub fn take_failed(&self) -> u64 {
        self.producer.context().failed.swap(0, Ordering::Relaxed)
    }

    /// Wait until Kafka has answered for every queued message. Blocks.
    /// Returns how many are left without an answer.
    pub fn flush(&self, limit: Duration) -> i32 {
        let _ = self.producer.flush(limit);
        self.producer.in_flight_count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_confirmed_messages_count_as_seen() {
        let metrics = Metrics::new().unwrap();
        let publisher = Publisher::new("127.0.0.1:9", metrics.clone()).unwrap();
        let deliveries = publisher.producer.context();

        deliveries.finished("failed".to_string(), Some(&KafkaError::Canceled));
        assert!(!publisher.confirmed("failed"));
        assert_eq!(metrics.errors.get(), 1);
        assert_eq!((publisher.take_failed(), publisher.take_failed()), (1, 0));

        deliveries.finished("delivered".to_string(), None);
        assert!(publisher.confirmed("delivered"));
        assert_eq!(metrics.errors.get(), 1);
    }
}
