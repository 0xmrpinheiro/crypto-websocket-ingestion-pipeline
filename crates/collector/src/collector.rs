use crate::backfill::{Backfill, Hole, Timing, MAX_TRADES};
use crate::config::CollectorConfig;
use crate::connection::ConnectionManager;
use crate::continuity::{Continuity, Finding, Gap, Reset, SkipReason, Skipped};
use crate::publisher::Publisher;
use crate::tls::client_config;
use anyhow::Context;
use crypto_shared::{lag_seconds, Metrics, NormalizedMessage, Trade};
use futures::{stream::StreamExt, SinkExt};
use prometheus::{HistogramVec, IntCounterVec};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::time::{timeout, Instant};
use tokio_tungstenite::tungstenite::http::Uri;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::{connect_async_tls_with_config, Connector};
use tracing::{debug, error, info, instrument, warn};

const STOP_TIMEOUT: Duration = Duration::from_secs(5);
const SUMMARY_INTERVAL: Duration = Duration::from_secs(10);
/// After a connection that worked for this long, the next delay is short again.
const STABLE_AFTER: Duration = Duration::from_secs(30);
/// Stream kinds whose events the shared types can read, spelled as Binance wants them.
const STREAM_KINDS: [&str; 5] = ["trade", "aggTrade", "depth", "depth@100ms", "kline_1m"];
/// Binance takes at most this many streams on one connection.
const MAX_STREAMS: usize = 1024;
/// The most holes in the trade ids that may wait to be filled.
const BACKFILL_QUEUE: usize = 1000;

/// What the collector measures beyond the shared counters.
struct StreamMetrics {
    trade_gaps: IntCounterVec,
    trade_ids_missed: IntCounterVec,
    agg_trade_gaps: IntCounterVec,
    agg_trade_ids_missed: IntCounterVec,
    depth_gaps: IntCounterVec,
    depth_ids_missed: IntCounterVec,
    not_checked: IntCounterVec,
    id_resets: IntCounterVec,
    receive_lag: HistogramVec,
    trades_backfilled: IntCounterVec,
    trade_gaps_not_filled: IntCounterVec,
}

impl StreamMetrics {
    fn new(metrics: &Metrics, streams: &[String]) -> anyhow::Result<Self> {
        let labels = |key| [key, "across_reconnect"];
        let this = Self {
            trade_gaps: metrics.counter_vec(
                "trade_id_gaps_total",
                "Holes in the trade ids of a symbol",
                &labels("symbol"),
            )?,
            trade_ids_missed: metrics.counter_vec(
                "trade_ids_missed_total",
                "Trade ids that never arrived",
                &labels("symbol"),
            )?,
            agg_trade_gaps: metrics.counter_vec(
                "agg_trade_id_gaps_total",
                "Holes in the aggregate trade ids of a symbol",
                &labels("symbol"),
            )?,
            agg_trade_ids_missed: metrics.counter_vec(
                "agg_trade_ids_missed_total",
                "Aggregate trade ids that never arrived",
                &labels("symbol"),
            )?,
            depth_gaps: metrics.counter_vec(
                "depth_update_gaps_total",
                "Holes in the update ids of an order-book stream",
                &labels("stream"),
            )?,
            depth_ids_missed: metrics.counter_vec(
                "depth_update_ids_missed_total",
                "Order-book update ids that never arrived",
                &labels("stream"),
            )?,
            not_checked: metrics.counter_vec(
                "events_not_checked_total",
                "Events that were not checked for gaps",
                &["kind", "reason"],
            )?,
            id_resets: metrics.counter_vec(
                "id_resets_total",
                "Ids that jumped too far to be a gap; checks go on from the new id",
                &["kind"],
            )?,
            receive_lag: metrics.lag_histogram(
                "receive_lag_seconds",
                "Seconds from the exchange's event time to receiving the event",
            )?,
            trades_backfilled: metrics.counter_vec(
                "trades_backfilled_total",
                "Trades fetched over REST to fill a hole in the trade ids",
                &["symbol"],
            )?,
            trade_gaps_not_filled: metrics.counter_vec(
                "trade_gaps_not_filled_total",
                "Holes in the trade ids that the backfill could not fill completely",
                &["symbol"],
            )?,
        };
        // Show zeros for the streams that are read, before anything happens.
        let reads_agg_trades = streams.iter().any(|stream| stream.ends_with("@aggTrade"));
        for kind in ["trade", "depth"].into_iter().chain(reads_agg_trades.then_some("aggTrade")) {
            this.id_resets.with_label_values(&[kind]);
            for reason in SkipReason::ALL {
                this.not_checked.with_label_values(&[kind, reason.label()]);
            }
        }
        for stream in streams {
            for across in ["false", "true"] {
                if let Some(symbol) = stream.strip_suffix("@trade") {
                    let symbol = symbol.to_uppercase();
                    this.trade_gaps.with_label_values(&[&symbol, across]);
                    this.trade_ids_missed.with_label_values(&[&symbol, across]);
                } else if let Some(symbol) = stream.strip_suffix("@aggTrade") {
                    let symbol = symbol.to_uppercase();
                    this.agg_trade_gaps.with_label_values(&[&symbol, across]);
                    this.agg_trade_ids_missed.with_label_values(&[&symbol, across]);
                } else if !stream.ends_with("@kline_1m") {
                    this.depth_gaps.with_label_values(&[stream, across]);
                    this.depth_ids_missed.with_label_values(&[stream, across]);
                }
            }
            if let Some(symbol) = stream.strip_suffix("@trade") {
                let symbol = symbol.to_uppercase();
                this.trades_backfilled.with_label_values(&[&symbol]);
                this.trade_gaps_not_filled.with_label_values(&[&symbol]);
            }
        }
        Ok(this)
    }

    fn count(&self, gap: &Gap) {
        let labels = [gap.key.as_str(), if gap.across_reconnect { "true" } else { "false" }];
        let (gaps, missed) = match gap.kind {
            "trade" => (&self.trade_gaps, &self.trade_ids_missed),
            "aggTrade" => (&self.agg_trade_gaps, &self.agg_trade_ids_missed),
            _ => (&self.depth_gaps, &self.depth_ids_missed),
        };
        gaps.with_label_values(&labels).inc();
        missed.with_label_values(&labels).inc_by(gap.missing());
    }
}

pub struct Collector {
    config: CollectorConfig,
    connection_manager: ConnectionManager,
    publisher: Publisher,
    metrics: Metrics,
    stream_metrics: StreamMetrics,
    continuity: Mutex<Continuity>,
    tls: Arc<rustls::ClientConfig>,
    ws_url: String,
    /// Where holes in the trade ids go to be filled, when `backfill_trades` is on.
    holes: Option<mpsc::Sender<Hole>>,
    /// What [`Self::run`] starts the filling with.
    backfill: Mutex<Option<(Backfill, mpsc::Receiver<Hole>)>>,
}

impl Collector {
    pub fn new(
        config: CollectorConfig,
        connection_manager: ConnectionManager,
        metrics: Metrics,
    ) -> anyhow::Result<Self> {
        config.check()?;
        let streams = stream_names(&config.symbols, &config.streams)?;
        let ws_url = combined_stream_url(&config.binance_base_url, &streams)?;
        let publisher = Publisher::new(&config.kafka_brokers.join(","), metrics.clone())?;
        let tls = Arc::new(client_config(config.tls_ca_file.as_deref())?);
        let stream_metrics = StreamMetrics::new(&metrics, &streams)?;
        let (holes, backfill) = if config.backfill_trades {
            let url = &config.binance_rest_url;
            anyhow::ensure!(
                is_http_url(url),
                "binance_rest_url must be http://host or https://host, not {url:?}"
            );
            let tls = client_config(config.tls_ca_file.as_deref())?;
            let backfill = Backfill::new(url, tls, metrics.clone(), Timing::default())?;
            let (sender, receiver) = mpsc::channel(BACKFILL_QUEUE);
            (Some(sender), Some((backfill, receiver)))
        } else {
            (None, None)
        };

        Ok(Self {
            config,
            connection_manager,
            publisher,
            metrics,
            stream_metrics,
            continuity: Mutex::new(Continuity::new(&streams)),
            tls,
            ws_url,
            holes,
            backfill: Mutex::new(backfill),
        })
    }

    pub async fn run(self: Arc<Self>) -> anyhow::Result<()> {
        let backfill = self.backfill.lock().expect("not poisoned").take();
        if let Some((backfill, holes)) = backfill {
            info!("Trades missing in a hole are fetched from {}", self.config.binance_rest_url);
            tokio::spawn(self.clone().fill_holes(backfill, holes));
        }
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
        self.continuity.lock().expect("not poisoned").new_connection();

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
                let lag = lag_seconds(msg.event_time(), SystemTime::now());
                self.stream_metrics.receive_lag.with_label_values(&[msg.kind()]).observe(lag);
                let finding = self.continuity.lock().expect("not poisoned").check(&msg);
                match finding {
                    Some(Finding::Gap(gap)) => {
                        self.report(&gap);
                        self.queue_backfill(&gap);
                    }
                    Some(Finding::Reset(reset)) => self.report_reset(&reset),
                    Some(Finding::Skipped(skipped)) => self.report_skipped(&skipped),
                    None => {}
                }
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

    /// Gaps are counted and logged. Missing trades are fetched only by the backfill.
    fn report(&self, gap: &Gap) {
        self.stream_metrics.count(gap);
        let (what, ids) = match gap.kind {
            "trade" => ("trades", "trade ids"),
            "aggTrade" => ("aggregate trades", "aggregate trade ids"),
            _ => ("order-book updates", "update ids"),
        };
        let when = if gap.across_reconnect { " after a reconnect" } else { "" };
        warn!(
            "Gap in {what} of {}{when}: {} {ids} missing, {} to {}",
            gap.key,
            gap.missing(),
            gap.expected,
            gap.received - 1
        );
    }

    fn report_reset(&self, reset: &Reset) {
        self.stream_metrics.id_resets.with_label_values(&[reset.kind]).inc();
        let ids = match reset.kind {
            "trade" => "Trade ids",
            "aggTrade" => "Aggregate trade ids",
            _ => "Update ids",
        };
        warn!(
            "{ids} of {} jumped from {} to {}, too far for a gap: checks go on from {}",
            reset.key, reset.previous, reset.received, reset.received
        );
    }

    /// The event is still sent to Kafka.
    fn report_skipped(&self, skipped: &Skipped) {
        let labels = [skipped.kind, skipped.reason.label()];
        self.stream_metrics.not_checked.with_label_values(&labels).inc();
        // The name comes from the server: keep the log line short.
        let name: String = skipped.key.chars().take(64).collect();
        match skipped.reason {
            SkipReason::UnexpectedStream => {
                warn!(
                    "Not checked for gaps: {} event for {name:?}, which was not asked for",
                    skipped.kind
                )
            }
            SkipReason::FirstIdAfterLast => {
                warn!("Not checked for gaps: order-book update of {name:?} whose first id is after its last")
            }
        }
    }

    /// Hand a hole in the trade ids to the backfill, when it is on.
    fn queue_backfill(&self, gap: &Gap) {
        let Some(holes) = &self.holes else { return };
        if gap.kind != "trade" {
            return;
        }
        let hole = Hole { symbol: gap.key.clone(), first: gap.expected, last: gap.received - 1 };
        let refused = if hole.trades() > MAX_TRADES {
            format!("more than {MAX_TRADES} trades")
        } else {
            match holes.try_send(hole.clone()) {
                Ok(()) => return,
                Err(TrySendError::Full(_)) => format!("{BACKFILL_QUEUE} holes are already waiting"),
                Err(TrySendError::Closed(_)) => "the backfill has stopped".to_string(),
            }
        };
        self.not_filled(&hole, &refused);
    }

    /// Fill the holes that [`Self::queue_backfill`] hands over, one after the other.
    async fn fill_holes(self: Arc<Self>, mut backfill: Backfill, mut holes: mpsc::Receiver<Hole>) {
        while let Some(hole) = holes.recv().await {
            let filled = backfill.fill(&hole, |trade| self.publish_backfilled(trade)).await;
            let (symbol, first, last) = (&hole.symbol, hole.first, hole.last);
            match filled.missing {
                None => info!(
                    "Filled the gap in trades of {symbol}: {} trades fetched, {first} to {last}",
                    filled.fetched
                ),
                Some(reason) => {
                    let fetched = format!("{} of {} trades fetched", filled.fetched, hole.trades());
                    self.not_filled(&hole, &format!("{fetched}; {reason}"));
                }
            }
        }
    }

    fn not_filled(&self, hole: &Hole, reason: &str) {
        self.stream_metrics.trade_gaps_not_filled.with_label_values(&[&hole.symbol]).inc();
        warn!(
            "Gap in trades of {} not filled, {} to {}: {reason}",
            hole.symbol, hole.first, hole.last
        );
    }

    /// Send a trade fetched over REST to Kafka, like one from the WebSocket.
    async fn publish_backfilled(&self, trade: Trade) {
        let symbol = trade.symbol.clone();
        let msg = NormalizedMessage::Trade(trade);
        if self.publisher.confirmed(&msg.id()) {
            return;
        }
        self.stream_metrics.trades_backfilled.with_label_values(&[&symbol]).inc();
        if let Err(error) = self.publish_to_kafka(&msg).await {
            warn!("Cannot send a fetched trade to Kafka: {error:#}");
            self.metrics.increment_errors();
        }
    }

    async fn publish_to_kafka(&self, msg: &NormalizedMessage) -> anyhow::Result<()> {
        let topic = match msg {
            NormalizedMessage::OrderBook(_) => &self.config.kafka_topic_order_books,
            NormalizedMessage::Trade(_) => &self.config.kafka_topic_trades,
            NormalizedMessage::AggTrade(_) => &self.config.kafka_topic_agg_trades,
            NormalizedMessage::Kline(_) => &self.config.kafka_topic_klines,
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

/// The stream names for every symbol and kind, such as `btcusdt@trade`. Names are
/// trimmed and repeated ones are dropped. Symbols are lowercased, and kinds are
/// spelled as in [`STREAM_KINDS`] whatever their case: Binance ignores `aggtrade`.
fn stream_names(symbols: &[String], kinds: &[String]) -> anyhow::Result<Vec<String>> {
    let symbols = clean_list("symbols", symbols, |name| {
        let name = name.to_lowercase();
        anyhow::ensure!(
            name.chars().all(|c| c.is_alphanumeric() || "-_.".contains(c)),
            "symbols must be names such as btcusdt, not {name:?}"
        );
        Ok(name)
    })?;
    let kinds = clean_list("streams", kinds, |kind| {
        let known = STREAM_KINDS.iter().find(|known| known.eq_ignore_ascii_case(kind));
        let kinds = STREAM_KINDS.join(", ");
        known
            .map(|known| known.to_string())
            .with_context(|| format!("streams can be {kinds}, not {kind:?}"))
    })?;

    let names: Vec<String> = symbols
        .iter()
        .flat_map(|symbol| kinds.iter().map(move |kind| format!("{symbol}@{kind}")))
        .collect();
    anyhow::ensure!(
        names.len() <= MAX_STREAMS,
        "{} symbols times {} streams is {} streams, more than the {MAX_STREAMS} that one connection takes",
        symbols.len(),
        kinds.len(),
        names.len()
    );
    Ok(names)
}

/// Trims each value, refuses empty ones and passes the others through `clean_one`,
/// which returns the value to use or why it cannot be used.
fn clean_list(
    setting: &str,
    values: &[String],
    clean_one: impl Fn(&str) -> anyhow::Result<String>,
) -> anyhow::Result<Vec<String>> {
    let mut clean: Vec<String> = Vec::new();
    for value in values {
        let value = value.trim();
        anyhow::ensure!(!value.is_empty(), "empty entry in {setting}");
        let value = clean_one(value)?;
        if !clean.contains(&value) {
            clean.push(value);
        }
    }
    anyhow::ensure!(!clean.is_empty(), "{setting} is empty");
    Ok(clean)
}

fn combined_stream_url(base_url: &str, streams: &[String]) -> anyhow::Result<String> {
    anyhow::ensure!(
        is_websocket_url(base_url),
        "binance_base_url must be ws://host or wss://host, not {base_url:?}"
    );
    Ok(format!("{}/stream?streams={}", base_url.trim_end_matches('/'), streams.join("/")))
}

fn is_websocket_url(url: &str) -> bool {
    is_base_url(url, ["ws", "wss"])
}

fn is_http_url(url: &str) -> bool {
    is_base_url(url, ["http", "https"])
}

/// A URL with one of these schemes and a host, and without a query or fragment.
fn is_base_url(url: &str, schemes: [&str; 2]) -> bool {
    let Ok(uri) = url.parse::<Uri>() else { return false };
    let Some(authority) = uri.authority() else { return false };
    let host = authority.host();
    // `port()` is also empty for a port that is too large.
    let has_bad_port = authority.port_u16().is_none() && authority.as_str().len() != host.len();
    uri.scheme_str().is_some_and(|scheme| schemes.contains(&scheme))
        && !host.is_empty()
        && !has_bad_port
        && uri.query().is_none()
        && !url.contains('#')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(values: &[&str]) -> Vec<String> {
        values.iter().map(|s| s.to_string()).collect()
    }

    fn url_for(symbols: &[&str], kinds: &[&str]) -> anyhow::Result<String> {
        combined_stream_url("wss://example/", &stream_names(&list(symbols), &list(kinds))?)
    }

    fn url(symbols: &[&str]) -> anyhow::Result<String> {
        url_for(symbols, &["depth@100ms", "trade"])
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
            let name = symbol.trim().to_lowercase();
            assert!(error.contains(&format!("{name:?}")), "{error}");
        }
    }

    #[test]
    fn builds_the_url_from_the_stream_list() {
        assert_eq!(
            url_for(&["btcusdt", "ethusdt"], &["trade"]).unwrap(),
            "wss://example/stream?streams=btcusdt@trade/ethusdt@trade"
        );
        assert_eq!(
            url_for(&["btcusdt"], &[" Trade ", "depth", "depth@100ms", "trade"]).unwrap(),
            "wss://example/stream?streams=btcusdt@trade/btcusdt@depth/btcusdt@depth@100ms"
        );
    }

    #[test]
    fn spells_stream_kinds_as_binance_does() {
        // Binance sends nothing for btcusdt@aggtrade or btcusdt@KLINE_1M.
        assert_eq!(
            url_for(&["BTCUSDT"], &["aggtrade", " AggTrade ", "KLINE_1M", "aggTrade"]).unwrap(),
            "wss://example/stream?streams=btcusdt@aggTrade/btcusdt@kline_1m"
        );
    }

    #[test]
    fn rejects_stream_kinds_it_cannot_read() {
        for kind in ["aggTrades", "depth5", "depth@1000ms", "kline_5m", "ticker", "trade/x"] {
            let error = url_for(&["btcusdt"], &[kind]).unwrap_err().to_string();
            let start = "streams can be trade, aggTrade, depth, depth@100ms, kline_1m, not";
            assert_eq!(error, format!("{start} {kind:?}"));
        }
        assert_eq!(url_for(&["btcusdt"], &[]).unwrap_err().to_string(), "streams is empty");
        let error = url_for(&["btcusdt"], &["trade", ""]).unwrap_err().to_string();
        assert_eq!(error, "empty entry in streams");
    }

    #[test]
    fn rejects_more_streams_than_one_connection_takes() {
        let symbols: Vec<String> = (0..513).map(|n| format!("s{n}")).collect();
        let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
        assert!(url_for(&symbols[..512], &["trade", "depth"]).is_ok());
        let error = url_for(&symbols, &["trade", "depth"]).unwrap_err().to_string();
        assert!(error.starts_with("513 symbols times 2 streams is 1026 streams"), "{error}");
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
            let error = combined_stream_url(base, &list(&["btcusdt@trade"])).unwrap_err();
            assert!(error.to_string().starts_with("binance_base_url must be"), "{error}");
        }
        for base in ["ws://localhost:8080", "wss://example/path", "ws://[::1]:80", "ws://[::1]"] {
            assert!(combined_stream_url(base, &list(&["btcusdt@trade"])).is_ok(), "{base}");
        }
    }

    #[test]
    fn checks_the_rest_url_only_when_the_backfill_is_on() {
        for url in ["https://api.binance.com", "http://127.0.0.1:8080/", "https://example/path"] {
            assert!(is_http_url(url), "{url}");
        }
        for url in ["wss://api.binance.com", "api.binance.com", "", "https://", "https://x?y=1"] {
            assert!(!is_http_url(url), "{url}");
        }

        let config = CollectorConfig::from_file("../../config/collector.toml").unwrap();
        let bad = CollectorConfig { binance_rest_url: "ftp://example".to_string(), ..config };
        let manager = || ConnectionManager::new(bad.clone());
        let new = |config| Collector::new(config, manager(), Metrics::new().unwrap());
        assert!(new(bad.clone()).is_ok());
        let error = new(CollectorConfig { backfill_trades: true, ..bad.clone() }).err().unwrap();
        assert_eq!(
            error.to_string(),
            r#"binance_rest_url must be http://host or https://host, not "ftp://example""#
        );
    }
}
