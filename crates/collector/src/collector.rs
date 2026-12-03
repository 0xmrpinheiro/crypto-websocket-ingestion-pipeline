use crate::config::CollectorConfig;
use crate::connection::ConnectionManager;
use crate::publisher::Publisher;
use crate::tls::client_config;
use anyhow::Context;
use crypto_shared::{Metrics, NormalizedMessage};
use futures::{stream::StreamExt, SinkExt};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{timeout, Instant};
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::{connect_async_tls_with_config, Connector};
use tracing::{debug, error, info, instrument, warn};

const STOP_TIMEOUT: Duration = Duration::from_secs(5);
const SUMMARY_INTERVAL: Duration = Duration::from_secs(10);

pub struct Collector {
    config: CollectorConfig,
    connection_manager: ConnectionManager,
    publisher: Publisher,
    metrics: Metrics,
    tls: Arc<rustls::ClientConfig>,
}

impl Collector {
    pub fn new(
        config: CollectorConfig,
        connection_manager: ConnectionManager,
        metrics: Metrics,
    ) -> anyhow::Result<Self> {
        let publisher = Publisher::new(&config.kafka_brokers.join(","), metrics.clone())?;
        let tls = Arc::new(client_config(config.tls_ca_file.as_deref())?);

        Ok(Self { config, connection_manager, publisher, metrics, tls })
    }

    pub async fn run(self: Arc<Self>) -> anyhow::Result<()> {
        let ws_url = combined_stream_url(&self.config.binance_base_url, &self.config.symbols)?;
        info!("Connecting to Binance WebSocket: {}", ws_url);

        loop {
            match self.connect_and_run(&ws_url).await {
                Ok(()) => info!("Connection closed by the server"),
                Err(e) => {
                    error!("Connection error: {:#}", e);
                    self.metrics.increment_errors();
                }
            }
            self.metrics.increment_reconnects();
            let delay = self.connection_manager.next_backoff();
            info!("Reconnecting in {:?}", delay);
            tokio::time::sleep(delay).await;
        }
    }

    /// Returns when the connection ends. A connection on which nothing arrives
    /// counts as dead: Binance sends a ping every 20 seconds.
    #[instrument(skip_all)]
    async fn connect_and_run(&self, ws_url: &str) -> anyhow::Result<()> {
        let stale_after = Duration::from_millis(self.config.stale_after_ms);
        let connector = Connector::Rustls(self.tls.clone());
        let connect = connect_async_tls_with_config(ws_url, None, false, Some(connector));
        let (ws_stream, _) = timeout(stale_after, connect).await.context("connecting")??;
        info!("WebSocket connection established");

        let (mut write, mut read) = ws_stream.split();
        let mut received = 0u64;
        let mut summary_at = Instant::now() + SUMMARY_INTERVAL;

        while let Some(msg) = timeout(stale_after, read.next()).await.context("no data")? {
            match msg? {
                Message::Text(text) => {
                    self.connection_manager.reset_backoff();
                    received += 1;
                    if let Some(normalized) = self.process_message(&text) {
                        self.publish_to_kafka(&normalized).await?;
                    }
                }
                Message::Ping(ping) => {
                    self.connection_manager.reset_backoff();
                    let _ = write.send(Message::Pong(ping)).await;
                }
                Message::Close(close_frame) => {
                    info!("WebSocket closed: {:?}", close_frame);
                    break;
                }
                _ => {}
            }

            if Instant::now() >= summary_at {
                let failed = self.publisher.take_failed();
                info!("Received {received} messages, {failed} not delivered to Kafka");
                received = 0;
                summary_at = Instant::now() + SUMMARY_INTERVAL;
            }
        }

        Ok(())
    }

    fn process_message(&self, text: &str) -> Option<NormalizedMessage> {
        match serde_json::from_str::<crypto_shared::BinanceStreamEvent>(text) {
            Ok(event) => {
                let msg = NormalizedMessage::from(event);
                if self.publisher.confirmed(&msg.id()) {
                    return None;
                }

                self.metrics.increment_messages();
                debug!("Processed message: {}", text);
                Some(msg)
            }
            Err(e) => {
                warn!("Failed to parse message: {}", e);
                self.metrics.increment_errors();
                None
            }
        }
    }

    async fn publish_to_kafka(&self, msg: &NormalizedMessage) -> anyhow::Result<()> {
        let topic = match msg {
            NormalizedMessage::OrderBook(_) => &self.config.kafka_topic_order_books,
            NormalizedMessage::Trade(_) => &self.config.kafka_topic_trades,
        };

        let payload = serde_json::to_string(msg)?;
        self.publisher.send(topic, msg.stream_id(), &payload, msg.id()).await;
        Ok(())
    }

    /// Wait until Kafka has confirmed the messages that are still queued.
    pub async fn stop(self: Arc<Self>) {
        info!("Stopping, sending queued messages to Kafka");
        let this = self.clone();
        let unsent = tokio::task::spawn_blocking(move || this.publisher.flush(STOP_TIMEOUT)).await;
        match unsent {
            Ok(0) => {}
            Ok(count) => warn!("{} messages were not sent", count),
            Err(e) => warn!("Failed to send queued messages: {}", e),
        }
    }

    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }
}

fn combined_stream_url(base_url: &str, symbols: &[String]) -> anyhow::Result<String> {
    let mut names: Vec<String> = Vec::new();
    for symbol in symbols {
        let name = symbol.trim().to_lowercase();
        anyhow::ensure!(!name.is_empty(), "empty entry in symbols");
        if !names.contains(&name) {
            names.push(name);
        }
    }
    anyhow::ensure!(!names.is_empty(), "symbols is empty");

    let streams: Vec<String> =
        names.iter().map(|name| format!("{name}@depth@100ms/{name}@trade")).collect();
    Ok(format!("{}/stream?streams={}", base_url.trim_end_matches('/'), streams.join("/")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(symbols: &[&str]) -> anyhow::Result<String> {
        let symbols: Vec<String> = symbols.iter().map(|s| s.to_string()).collect();
        combined_stream_url("wss://example/", &symbols)
    }

    #[test]
    fn builds_the_url_from_clean_symbols() {
        assert_eq!(
            url(&[" BTCUSDT ", "ethusdt", "btcusdt"]).unwrap(),
            "wss://example/stream?streams=\
             btcusdt@depth@100ms/btcusdt@trade/ethusdt@depth@100ms/ethusdt@trade"
        );
    }

    #[test]
    fn rejects_empty_symbols() {
        assert!(url(&["btcusdt", " "]).is_err());
        assert!(url(&[]).is_err());
    }
}
