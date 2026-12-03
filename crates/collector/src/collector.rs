use crate::config::CollectorConfig;
use crate::connection::ConnectionManager;
use crate::tls::client_config;
use crypto_shared::{CircuitBreaker, Deduplicator, Metrics, NormalizedMessage};
use futures::{stream::StreamExt, SinkExt};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use std::sync::Arc;
use std::time::Duration;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::{connect_async_tls_with_config, Connector};
use tracing::{error, info, instrument, warn};

const STOP_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Collector {
    config: CollectorConfig,
    connection_manager: Arc<ConnectionManager>,
    kafka_producer: FutureProducer,
    deduplicator: Arc<Deduplicator>,
    circuit_breaker: Arc<CircuitBreaker>,
    metrics: Arc<Metrics>,
    tls: Arc<rustls::ClientConfig>,
}

impl Collector {
    pub fn new(
        config: CollectorConfig,
        connection_manager: ConnectionManager,
        metrics: Metrics,
    ) -> anyhow::Result<Self> {
        let kafka_producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", config.kafka_brokers.join(","))
            .set("message.timeout.ms", "5000")
            .set("compression.codec", "snappy")
            .set("batch.size", "10000")
            .create()
            .expect("Failed to create Kafka producer");

        let tls = Arc::new(client_config(config.tls_ca_file.as_deref())?);

        Ok(Self {
            config,
            connection_manager: Arc::new(connection_manager),
            kafka_producer,
            deduplicator: Arc::new(Deduplicator::new(100_000, Duration::from_secs(300))),
            circuit_breaker: Arc::new(CircuitBreaker::new(5, Duration::from_secs(30))),
            metrics: Arc::new(metrics),
            tls,
        })
    }

    pub async fn run(self: Arc<Self>) -> anyhow::Result<()> {
        let ws_url = self.build_combined_stream_url();
        info!("Connecting to Binance WebSocket: {}", ws_url);

        loop {
            if !self.circuit_breaker.check_state().await {
                warn!("Circuit breaker open, skipping connection");
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            match self.connect_and_run(&ws_url).await {
                Ok(_) => {
                    info!("Connection closed normally, reconnecting...");
                    self.connection_manager.reset_backoff();
                }
                Err(e) => {
                    error!("Connection error: {}, attempting reconnect", e);
                    self.circuit_breaker.record_failure();
                    self.metrics.increment_errors();
                    self.metrics.increment_reconnects();
                    let backoff = self.connection_manager.next_backoff();
                    tokio::time::sleep(backoff).await;
                }
            }
        }
    }

    #[instrument(skip(self))]
    async fn connect_and_run(&self, ws_url: &str) -> anyhow::Result<()> {
        let connector = Connector::Rustls(self.tls.clone());
        let (ws_stream, _) =
            connect_async_tls_with_config(ws_url, None, false, Some(connector)).await?;
        info!("WebSocket connection established");

        self.circuit_breaker.record_success();
        self.connection_manager.reset_backoff();

        let (mut write, mut read) = ws_stream.split();

        while let Some(msg) = read.next().await {
            match msg {
                Ok(Message::Text(text)) => {
                    if let Some(normalized) = self.process_message(&text).await {
                        self.publish_to_kafka(&normalized).await?;
                    }
                }
                Ok(Message::Ping(ping)) => {
                    let _ = write.send(Message::Pong(ping)).await;
                }
                Ok(Message::Close(close_frame)) => {
                    info!("WebSocket closed: {:?}", close_frame);
                    break;
                }
                Err(e) => {
                    error!("WebSocket error: {}", e);
                    self.circuit_breaker.record_failure();
                    self.metrics.increment_errors();
                    break;
                }
                _ => {}
            }
        }

        Ok(())
    }

    #[instrument(skip(self))]
    async fn process_message(&self, text: &str) -> Option<NormalizedMessage> {
        match serde_json::from_str::<crypto_shared::BinanceStreamEvent>(text) {
            Ok(event) => {
                let msg = NormalizedMessage::from(event);
                let id = msg.id();

                if self.deduplicator.seen(&id).await {
                    return None;
                }
                self.deduplicator.mark_seen(id).await;

                self.metrics.increment_messages();
                info!("Processed message: {}", msg.stream_id());
                Some(msg)
            }
            Err(e) => {
                warn!("Failed to parse message: {}", e);
                self.metrics.increment_errors();
                None
            }
        }
    }

    #[instrument(skip(self, msg))]
    async fn publish_to_kafka(&self, msg: &NormalizedMessage) -> anyhow::Result<()> {
        let topic = match msg {
            NormalizedMessage::OrderBook(_) => &self.config.kafka_topic_order_books,
            NormalizedMessage::Trade(_) => &self.config.kafka_topic_trades,
        };

        let payload = serde_json::to_string(msg)?;
        let record = FutureRecord::to(topic).payload(&payload).key(msg.stream_id());

        self.kafka_producer
            .send(record, Duration::from_secs(5))
            .await
            .map(|_| ())
            .map_err(|(e, _)| anyhow::anyhow!("Kafka send error: {}", e))
    }

    /// Wait until Kafka has confirmed the messages that are still queued.
    pub async fn stop(&self) {
        info!("Stopping, sending queued messages to Kafka");
        let producer = self.kafka_producer.clone();
        let flushed = tokio::task::spawn_blocking(move || producer.flush(STOP_TIMEOUT)).await;
        if !matches!(flushed, Ok(Ok(()))) {
            warn!("{} messages were not sent", self.kafka_producer.in_flight_count());
            self.metrics.increment_errors();
        }
    }

    fn build_combined_stream_url(&self) -> String {
        let mut streams = Vec::new();

        for symbol in &self.config.symbols {
            streams.push(format!("{}@depth@100ms", symbol.to_lowercase()));
            streams.push(format!("{}@trade", symbol.to_lowercase()));
        }

        format!(
            "{}/stream?streams={}",
            self.config.binance_base_url.trim_end_matches('/'),
            streams.join("/")
        )
    }

    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }
}
