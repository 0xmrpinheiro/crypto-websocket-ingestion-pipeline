use crate::batch::{shorten, Batch, Entry};
use crate::config::ProcessorConfig;
use crate::store;
use anyhow::Context;
use crypto_shared::{lag_seconds, Metrics, NormalizedMessage};
use prometheus::HistogramVec;
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{
    BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer,
};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{Header, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Offset, TopicPartitionList};
use sqlx::PgPool;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::time::{interval, timeout, Instant, MissedTickBehavior};
use tracing::{error, info, warn};

const FLUSH_INTERVAL: Duration = Duration::from_millis(100);
const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(30);
/// Limit for each of the two steps of a shutdown: the last flush, leaving the group.
const STOP_TIMEOUT: Duration = Duration::from_secs(4);
/// Reading pauses when this many full batches wait for the database.
const MAX_WAITING_BATCHES: usize = 10;

/// How much of a message that is too large for the DLQ is kept.
const STUB_BYTES: usize = 1000;
/// How much is sent to the DLQ at a time. Each part has to be confirmed within
/// `message.timeout.ms`, also when the connection is slow.
const DLQ_PART_BYTES: usize = 1_000_000;
/// Sending to the DLQ for longer would keep us from polling, and Kafka would drop us.
const DLQ_TIME: Duration = Duration::from_secs(60);

/// Reports failed offset commits, which would otherwise be silent, and notes when
/// Kafka has given us partitions.
struct GroupContext {
    metrics: Metrics,
    newly_assigned: AtomicBool,
}

impl ClientContext for GroupContext {}

impl ConsumerContext for GroupContext {
    fn commit_callback(&self, result: KafkaResult<()>, _offsets: &TopicPartitionList) {
        if let Err(e) = result {
            warn!("Failed to commit Kafka offsets: {}", e);
            self.metrics.increment_errors();
        }
    }

    fn post_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if matches!(rebalance, Rebalance::Assign(_)) {
            self.newly_assigned.store(true, Ordering::Relaxed);
        }
    }
}

pub struct Processor {
    config: ProcessorConfig,
    consumer: StreamConsumer<GroupContext>,
    dlq_producer: FutureProducer,
    pool: PgPool,
    metrics: Arc<Metrics>,
    store_lag: HistogramVec,
}

impl Processor {
    pub async fn new(config: ProcessorConfig, metrics: Metrics) -> anyhow::Result<Self> {
        config.check()?;
        let consumer: StreamConsumer<GroupContext> = ClientConfig::new()
            .set("bootstrap.servers", config.kafka_brokers.join(","))
            .set("group.id", "crypto-processor")
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .create_with_context(GroupContext {
                metrics: metrics.clone(),
                newly_assigned: AtomicBool::new(false),
            })?;

        let dlq_producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", config.kafka_brokers.join(","))
            .set("message.timeout.ms", "5000")
            // One per request, so that a message that is too large fails alone.
            .set("batch.num.messages", "1")
            .create()?;

        let store_lag = metrics.lag_histogram(
            "store_lag_seconds",
            "Seconds from the exchange's event time to the database commit that stored the event",
        )?;
        let pool = store::connect(&config.postgres_url).await?;
        consumer.subscribe(&config.topics())?;

        let metrics = Arc::new(metrics);
        Ok(Self { config, consumer, dlq_producer, pool, metrics, store_lag })
    }

    /// Runs until `shutdown` completes, then stores what is left and leaves the
    /// consumer group, so that the next processor can start reading at once.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> anyhow::Result<()> {
        info!("Processor started, consuming from topics");

        let batch_size = self.config.batch_size.max(1);
        let max_waiting = batch_size.saturating_mul(MAX_WAITING_BATCHES);
        tokio::pin!(shutdown);
        let mut batch = Batch::default();
        let mut paused = false;
        let mut retry_delay = FIRST_RETRY;
        let mut retry_at: Option<Instant> = None;
        let mut flush_ticker = interval(FLUSH_INTERVAL);
        flush_ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            let ticked = tokio::select! {
                _ = &mut shutdown => break,
                _ = flush_ticker.tick() => true,
                received = self.consumer.recv() => {
                    match received {
                        Ok(message) => self.receive(&mut batch, &message),
                        Err(e) => {
                            error!("Kafka consumer error: {}", e);
                            self.metrics.increment_errors();
                        }
                    }
                    // Keep polling while paused, or Kafka drops us from the group.
                    if batch.len() >= max_waiting {
                        self.pause();
                        paused = true;
                    }
                    false
                }
            };

            // A partition that was taken away and given back still has its old pause
            // mark, and a new one has none.
            if self.consumer.context().newly_assigned.swap(false, Ordering::Relaxed) {
                if paused {
                    self.pause();
                } else {
                    self.resume();
                }
            }

            let wanted = ticked && !batch.is_empty() || batch.len() >= batch_size;
            if !wanted || retry_at.is_some_and(|at| Instant::now() < at) {
                continue;
            }

            let flushed = tokio::select! {
                result = self.flush(&batch) => result,
                _ = &mut shutdown => break,
            };
            match flushed {
                Ok(()) => {
                    batch.clear();
                    self.metrics.set_unstored_since(None);
                    retry_at = None;
                    retry_delay = FIRST_RETRY;
                    if paused {
                        self.resume();
                        paused = false;
                    }
                }
                Err(e) => {
                    let waiting = batch.len();
                    error!("Failed to flush {waiting} messages, retry in {retry_delay:?}: {e:#}");
                    self.metrics.increment_errors();
                    retry_at = Some(Instant::now() + retry_delay);
                    retry_delay = (retry_delay * 2).min(MAX_RETRY);
                }
            }
        }

        self.stop(batch).await;
        Ok(())
    }

    async fn stop(self, batch: Batch) {
        info!("Stopping with {} messages to flush", batch.len());
        let stored = match timeout(STOP_TIMEOUT, self.store(&batch)).await {
            Ok(Ok(())) => true,
            Ok(Err(e)) => {
                warn!("Last flush failed, its messages will be read again: {e:#}");
                false
            }
            Err(_) => {
                warn!("Last flush took too long, its messages will be read again");
                false
            }
        };

        // These calls block, for a long time when Kafka is down.
        let (done, closed) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            if stored && !batch.is_empty() {
                self.commit_offsets(&batch, CommitMode::Sync);
            }
            drop(self);
            let _ = done.send(());
        });
        if timeout(STOP_TIMEOUT, closed).await.is_err() {
            warn!("Kafka did not confirm the end of the session in time");
        }
    }

    fn receive(&self, batch: &mut Batch, message: &impl Message) {
        if batch.is_empty() {
            self.metrics.set_unstored_since(Some(std::time::Instant::now()));
        }
        let decoded = batch.push(
            message.topic(),
            message.partition(),
            message.offset(),
            message.key().unwrap_or_default(),
            message.payload().unwrap_or_default(),
        );
        if decoded {
            self.metrics.increment_messages();
        } else {
            self.metrics.increment_errors();
        }
    }

    async fn flush(&self, batch: &Batch) -> anyhow::Result<()> {
        self.store(batch).await?;
        self.commit_offsets(batch, CommitMode::Async);
        Ok(())
    }

    /// Store the batch and send unusable messages to the DLQ topic. Offsets are
    /// committed only after this succeeds. After a failure at any point the whole
    /// batch can be sent through again, because rows already stored are skipped.
    async fn store(&self, batch: &Batch) -> anyhow::Result<()> {
        let mut messages: Vec<&NormalizedMessage> = Vec::with_capacity(batch.len());
        let mut entry_of_message = Vec::with_capacity(batch.len());
        let mut unusable: Vec<(usize, String)> = Vec::new();
        for (index, entry) in batch.entries().iter().enumerate() {
            match &entry.message {
                // Binance sends a candle again each time it changes: only the closed one
                // is stored.
                Ok(NormalizedMessage::Kline(kline)) if !kline.is_closed => {}
                Ok(message) => {
                    messages.push(message);
                    entry_of_message.push(index);
                }
                Err(reason) => unusable.push((index, reason.clone())),
            }
        }

        if !messages.is_empty() {
            let written = store::write(&self.pool, &messages).await.context("PostgreSQL")?;
            let now = SystemTime::now();
            for &index in &written.stored {
                let message = messages[index];
                let lag = lag_seconds(message.event_time(), now);
                self.store_lag.with_label_values(&[message.kind()]).observe(lag);
            }
            let rejected = written.rejected.len();
            let repeated = messages.len() as u64 - written.rows() - rejected as u64;
            info!(
                "Flushed {} trades, {} aggregate trades, {} order books and {} klines \
                 ({repeated} already stored)",
                written.trades, written.agg_trades, written.order_books, written.klines
            );
            for (message, reason) in written.rejected {
                self.metrics.increment_errors();
                unusable.push((entry_of_message[message], shorten(&reason)));
            }
        }

        self.send_to_dlq(batch, &unusable).await.context("DLQ")
    }

    /// Returns only after Kafka has confirmed every message. What was confirmed before
    /// a failure is not sent again with the same batch.
    async fn send_to_dlq(&self, batch: &Batch, unusable: &[(usize, String)]) -> anyhow::Result<()> {
        let started = Instant::now();
        let mut left: Vec<_> = unusable.iter().filter(|(i, _)| !batch.is_in_dlq(*i)).collect();
        left.reverse();

        while !left.is_empty() {
            anyhow::ensure!(started.elapsed() < DLQ_TIME, "{} messages are left", left.len());
            let mut bytes = 0;
            let mut deliveries = Vec::new();
            while let Some((index, reason)) = left.pop() {
                let entry = &batch.entries()[*index];
                warn!("Sending {} to the DLQ: {}", entry.source, reason);
                let delivery = self.deliver_to_dlq(entry, &entry.key, &entry.payload, reason);
                deliveries.push((*index, entry, reason, delivery));
                bytes += entry.payload.len();
                if bytes >= DLQ_PART_BYTES {
                    break;
                }
            }

            let mut failure = None;
            for (index, entry, reason, delivery) in deliveries {
                let result = match delivery.await {
                    Err(e) if is_too_large(&e) => {
                        let size = entry.payload.len();
                        warn!("{} is too large for the DLQ, sending its start", entry.source);
                        let reason = format!("start of a message of {size} bytes: {reason}");
                        let start = &entry.payload[..size.min(STUB_BYTES)];
                        self.deliver_to_dlq(entry, b"", start, &reason).await
                    }
                    result => result,
                };
                match result {
                    Ok(()) => batch.mark_in_dlq(index),
                    Err(e) => failure = Some(e),
                }
            }
            if let Some(e) = failure {
                return Err(e.into());
            }
        }
        Ok(())
    }

    fn deliver_to_dlq(
        &self,
        entry: &Entry,
        key: &[u8],
        payload: &[u8],
        reason: &str,
    ) -> impl Future<Output = KafkaResult<()>> {
        let headers = OwnedHeaders::new()
            .insert(Header { key: "error", value: Some(reason) })
            .insert(Header { key: "source", value: Some(&entry.source) });
        let record = FutureRecord::to(&self.config.kafka_topic_dlq)
            .key(key)
            .payload(payload)
            .headers(headers);
        let sent = self.dlq_producer.send_result(record).map_err(|(error, _)| error);
        async move {
            match sent?.await {
                Ok(result) => result.map(|_| ()).map_err(|(error, _)| error),
                Err(_) => Err(KafkaError::Canceled),
            }
        }
    }

    /// A failed commit loses nothing: the messages are read again and skipped.
    fn commit_offsets(&self, batch: &Batch, mode: CommitMode) {
        let mut offsets = TopicPartitionList::new();
        for (topic, partition, offset) in batch.next_offsets() {
            let _ = offsets.add_partition_offset(topic, partition, Offset::Offset(offset));
        }
        if let Err(e) = self.consumer.commit(&offsets, mode) {
            warn!("Failed to commit Kafka offsets: {}", e);
            self.metrics.increment_errors();
        }
    }

    fn pause(&self) {
        let result = self.consumer.assignment().and_then(|all| self.consumer.pause(&all));
        if let Err(e) = result {
            warn!("Failed to pause reading: {}", e);
        }
    }

    fn resume(&self) {
        let result = self.consumer.assignment().and_then(|all| self.consumer.resume(&all));
        if let Err(e) = result {
            warn!("Failed to resume reading: {}", e);
        }
    }

    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }
}

fn is_too_large(error: &KafkaError) -> bool {
    error.rdkafka_error_code() == Some(RDKafkaErrorCode::MessageSizeTooLarge)
}
