//! A WebSocket server that stands in for Binance.
//!
//! By default every connection gets the events in `fixtures/` whose streams it asks
//! for, as Binance does: with the collector's default settings, one trade and one
//! order-book update. With `REPLAY_EVENTS` set to more than 0, every connection gets
//! that many made-up events instead (see `crypto_collector::synthetic`). Settings,
//! all optional:
//!
//! - `REPLAY_EVENTS`: how many made-up events to send. 0 sends the fixtures.
//! - `REPLAY_RATE`: events per second. 0, the default, sends as fast as it can.
//! - `REPLAY_SEED`: the same seed gives the same events. Default 1.
//! - `REPLAY_SYMBOLS`: comma-separated. Default `synthausdt,synthbusdt`.
//! - `REPLAY_PORT`: default 8080.

use crypto_collector::synthetic::Generator;
use futures::{SinkExt, StreamExt};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::{Bytes, Message};
use tokio_tungstenite::{accept_hdr_async, WebSocketStream};

const FIXTURES: [&str; 4] = [
    include_str!("../../../fixtures/binance-trade.json"),
    include_str!("../../../fixtures/binance-depth.json"),
    include_str!("../../../fixtures/binance-aggtrade.json"),
    include_str!("../../../fixtures/binance-kline.json"),
];
/// Messages written before the socket is flushed.
const FLUSH_EVERY: u64 = 256;

#[derive(Debug, Clone)]
struct Settings {
    events: u64,
    rate: u64,
    seed: u64,
    symbols: Vec<String>,
}

fn setting<T: std::str::FromStr>(name: &str, default: T) -> anyhow::Result<T> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => {
            value.trim().parse().map_err(|_| anyhow::anyhow!("{name} is not a number: {value:?}"))
        }
        _ => Ok(default),
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let symbols = std::env::var("REPLAY_SYMBOLS")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "synthausdt,synthbusdt".to_string());
    let settings = Settings {
        events: setting("REPLAY_EVENTS", 0)?,
        rate: setting("REPLAY_RATE", 0)?,
        seed: setting("REPLAY_SEED", 1)?,
        symbols: symbols.split(',').map(str::to_string).collect(),
    };
    // Fail at the start, not on the first connection.
    Generator::new(settings.seed, &settings.symbols)?;
    let port: u16 = setting("REPLAY_PORT", 8080)?;

    let listener = TcpListener::bind(("0.0.0.0", port)).await?;
    if settings.events > 0 {
        eprintln!("Replay: {settings:?} on each connection, port {port}");
    }
    loop {
        let (stream, _) = listener.accept().await?;
        let settings = settings.clone();
        tokio::spawn(async move {
            if let Err(error) = replay(stream, settings).await {
                eprintln!("Replay connection closed: {error}");
            }
        });
    }
}

#[allow(clippy::result_large_err)] // the handshake callback's type is fixed
async fn replay(stream: TcpStream, settings: Settings) -> anyhow::Result<()> {
    let mut asked = String::new();
    let note_streams = |request: &Request, response: Response| {
        asked = request.uri().query().unwrap_or_default().to_string();
        Ok(response)
    };
    let mut websocket = accept_hdr_async(stream, note_streams).await?;
    if settings.events == 0 {
        for event in fixtures_for(&asked) {
            websocket.send(Message::Text(event.trim().into())).await?;
        }
    } else {
        send_made_up_events(&mut websocket, &settings).await?;
    }
    // Keep the socket open after the events so the collector doesn't reconnect
    // and replay indefinitely. A new connection gets the same events again.
    // Ping like the exchange does, so the collector sees a live connection.
    let mut ping = tokio::time::interval(Duration::from_secs(20));
    loop {
        tokio::select! {
            message = websocket.next() => match message.transpose()? {
                Some(message) if !message.is_close() => {}
                _ => return Ok(()),
            },
            _ = ping.tick() => websocket.send(Message::Ping(Bytes::new())).await?,
        }
    }
}

/// The fixtures of the streams named in a query such as `streams=btcusdt@trade/...`.
fn fixtures_for(query: &str) -> Vec<&'static str> {
    let asked = query.split('&').find_map(|pair| pair.strip_prefix("streams=")).unwrap_or("");
    let asked: Vec<&str> = asked.split('/').collect();
    let stream = |fixture: &str| {
        let fixture: serde_json::Value = serde_json::from_str(fixture).expect("fixtures are JSON");
        fixture["stream"].as_str().unwrap_or_default().to_string()
    };
    FIXTURES.into_iter().filter(|fixture| asked.contains(&stream(fixture).as_str())).collect()
}

async fn send_made_up_events(
    websocket: &mut WebSocketStream<TcpStream>,
    settings: &Settings,
) -> anyhow::Result<()> {
    let mut generator = Generator::new(settings.seed, &settings.symbols)?;
    let start = Instant::now();
    let mut sent = 0u64;
    while sent < settings.events {
        if settings.rate > 0 {
            // Event number `sent` is due `sent / rate` seconds after the start.
            let due = start + Duration::from_secs_f64(sent as f64 / settings.rate as f64);
            if due > Instant::now() {
                websocket.flush().await?;
                tokio::time::sleep_until(due).await;
            }
        }
        websocket.feed(Message::Text(generator.next_event(now_ms()).into())).await?;
        sent += 1;
        if sent.is_multiple_of(FLUSH_EVERY) {
            websocket.flush().await?;
        }
    }
    websocket.flush().await?;
    let seconds = start.elapsed().as_secs_f64();
    eprintln!(
        "Replay: sent {sent} events in {seconds:.1} s, {:.0} per second",
        sent as f64 / seconds
    );
    Ok(())
}

fn now_ms() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::fixtures_for;

    fn streams_sent(query: &str) -> Vec<String> {
        fixtures_for(query)
            .into_iter()
            .map(|fixture| {
                let fixture: serde_json::Value = serde_json::from_str(fixture).unwrap();
                fixture["stream"].as_str().unwrap().to_string()
            })
            .collect()
    }

    #[test]
    fn sends_only_the_fixtures_of_the_streams_asked_for() {
        // The collector's default settings.
        let default = "streams=btcusdt@depth@100ms/btcusdt@trade/ethusdt@depth@100ms/ethusdt@trade";
        assert_eq!(streams_sent(default), ["btcusdt@trade", "btcusdt@depth@100ms"]);
        let new_kinds = "streams=btcusdt@aggTrade/btcusdt@kline_1m";
        assert_eq!(streams_sent(new_kinds), ["btcusdt@aggTrade", "btcusdt@kline_1m"]);
        // Binance's spelling only, as Binance sends nothing for "aggtrade".
        assert!(streams_sent("streams=btcusdt@aggtrade/btcusdt@depth").is_empty());
        assert!(streams_sent("").is_empty());
    }
}
