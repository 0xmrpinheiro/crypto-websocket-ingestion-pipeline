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
use tokio_tungstenite::tungstenite::http::Uri;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::{connect_async_tls_with_config, Connector};
use tracing::{debug, error, info, instrument, warn};

const STOP_TIMEOUT: Duration = Duration::from_secs(5);
const SUMMARY_INTERVAL: Duration = Duration::from_secs(10);
/// After a connection that worked for this long, the next delay is short again.
const STABLE_AFTER: Duration = Duration::from_secs(30);

pub struct Collector {
    config: CollectorConfig,
    connection_manager: ConnectionManager,
    publisher: Publisher,
    metrics: Metrics,
    tls: Arc<rustls::ClientConfig>,
    ws_url: String,
}

impl Collector {
    pub fn new(
        config: CollectorConfig,
        connection_manager: ConnectionManager,
        metrics: Metrics,
    ) -> anyhow::Result<Self> {
        config.check()?;
        let ws_url = combined_stream_url(&config.binance_base_url, &config.symbols)?;
        let publisher = Publisher::new(&config.kafka_brokers.join(","), metrics.clone())?;
        let tls = Arc::new(client_config(config.tls_ca_file.as_deref())?);

        Ok(Self { config, connection_manager, publisher, metrics, tls, ws_url })
    }

    pub async fn run(self: Arc<Self>) -> anyhow::Result<()> {
        info!("Connecting to Binance WebSocket: {}", self.ws_url);

        loop {
            match self.connect_and_run().await {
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
    async fn connect_and_run(&self) -> anyhow::Result<()> {
        let stale_after = Duration::from_millis(self.config.stale_after_ms);
        let connector = Connector::Rustls(self.tls.clone());
        let connect = connect_async_tls_with_config(&self.ws_url, None, false, Some(connector));
        let (ws_stream, _) = timeout(stale_after, connect).await.context("connecting")??;
        info!("WebSocket connection established");

        let (mut write, mut read) = ws_stream.split();
        let mut received = 0u64;
        let stable_at = Instant::now() + STABLE_AFTER;
        let mut summary_at = Instant::now() + SUMMARY_INTERVAL;

        while let Some(msg) = timeout(stale_after, read.next()).await.context("no data")? {
            let msg = msg?;
            if Instant::now() >= stable_at {
                self.connection_manager.reset_backoff();
            }
            match msg {
                Message::Text(text) => {
                    received += 1;
                    if let Some(normalized) = self.process_message(&text) {
                        self.publish_to_kafka(&normalized).await?;
                    }
                }
                Message::Ping(ping) => {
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
    pub async fn stop(self: &Arc<Self>) {
        info!("Stopping, sending queued messages to Kafka");
        let this = self.clone();
        let unsent = tokio::task::spawn_blocking(move || this.publisher.flush(STOP_TIMEOUT)).await;
        match unsent {
            Ok(unsent) => {
                for _ in 0..unsent {
                    self.metrics.increment_errors();
                }
                let refused = self.publisher.take_failed();
                if unsent > 0 || refused > 0 {
                    warn!("{unsent} messages were not sent, {refused} not delivered to Kafka");
                }
            }
            Err(e) => warn!("Failed to send queued messages: {}", e),
        }
    }

    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }
}

fn combined_stream_url(base_url: &str, symbols: &[String]) -> anyhow::Result<String> {
    anyhow::ensure!(
        is_websocket_url(base_url),
        "binance_base_url must be ws://host or wss://host, not {base_url:?}"
    );

    let mut names: Vec<String> = Vec::new();
    for symbol in symbols {
        let name = symbol.trim().to_lowercase();
        anyhow::ensure!(!name.is_empty(), "empty entry in symbols");
        anyhow::ensure!(
            name.chars().all(|c| c.is_alphanumeric() || "-_.".contains(c)),
            "symbols must be names such as btcusdt, not {symbol:?}"
        );
        if !names.contains(&name) {
            names.push(name);
        }
    }
    anyhow::ensure!(!names.is_empty(), "symbols is empty");

    let streams: Vec<String> =
        names.iter().map(|name| format!("{name}@depth@100ms/{name}@trade")).collect();
    Ok(format!("{}/stream?streams={}", base_url.trim_end_matches('/'), streams.join("/")))
}

fn is_websocket_url(url: &str) -> bool {
    let Ok(uri) = url.parse::<Uri>() else { return false };
    let Some(authority) = uri.authority() else { return false };
    let host = authority.host();
    // `port()` is also empty for a port that is too large.
    let has_bad_port = authority.port_u16().is_none() && authority.as_str().len() != host.len();
    matches!(uri.scheme_str(), Some("ws" | "wss"))
        && !host.is_empty()
        && !has_bad_port
        && uri.query().is_none()
        && !url.contains('#')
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

    #[test]
    fn rejects_symbols_that_would_break_the_url() {
        for symbol in ["btc usdt", "btc/usdt", "btcusdt?x", "btcusdt ethusdt", "btc\tusdt"] {
            let error = url(&[symbol]).unwrap_err().to_string();
            assert!(error.contains(&format!("{symbol:?}")), "{error}");
        }
    }

    #[test]
    fn rejects_a_base_url_that_is_not_a_websocket() {
        for base in [
            "https://example",
            "example:443",
            "",
            "ws://",
            "wss://exa mple",
            "ws://example:99999",
            "ws://example?x=1",
            "ws://example#x",
            "ws:///stream",
        ] {
            let error = combined_stream_url(base, &["btcusdt".to_string()]).unwrap_err();
            assert!(error.to_string().starts_with("binance_base_url must be"), "{error}");
        }
        for base in ["ws://localhost:8080", "wss://example/path", "ws://[::1]:80", "ws://[::1]"] {
            assert!(combined_stream_url(base, &["btcusdt".to_string()]).is_ok(), "{base}");
        }
    }
}
