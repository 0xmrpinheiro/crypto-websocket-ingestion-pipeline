//! Gaps and lag as the running collector reports them in `/metrics`. No Kafka is needed.

mod common;

use common::Collector;
use futures::{SinkExt, StreamExt};
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn now_ms() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()
}

fn trade(id: u64) -> String {
    trade_of("BTCUSDT", id)
}

fn trade_of(symbol: &str, id: u64) -> String {
    let time = now_ms();
    let stream = symbol.to_lowercase();
    format!(
        r#"{{"stream":"{stream}@trade","data":{{"e":"trade","E":{time},"s":"{symbol}","t":{id},"p":"1.00","q":"1.0","T":{time},"m":true}}}}"#
    )
}

fn agg_trade(id: u64) -> String {
    agg_trade_of("BTCUSDT", id)
}

fn agg_trade_of(symbol: &str, id: u64) -> String {
    let time = now_ms();
    let stream = symbol.to_lowercase();
    format!(
        r#"{{"stream":"{stream}@aggTrade","data":{{"e":"aggTrade","E":{time},"s":"{symbol}","a":{id},"p":"1.00","q":"1.0","f":{id},"l":{id},"T":{time},"m":true,"M":true}}}}"#
    )
}

/// A candle of BTCUSDT without trades. `age` makes the event time older.
fn kline(closed: bool, age: u128) -> String {
    let time = now_ms() - age;
    let (open, close) = (time - time % 60_000, time - time % 60_000 + 59_999);
    format!(
        r#"{{"stream":"btcusdt@kline_1m","data":{{"e":"kline","E":{time},"s":"BTCUSDT","k":{{"t":{open},"T":{close},"s":"BTCUSDT","i":"1m","f":-1,"L":-1,"o":"1.00","c":"1.00","h":"1.00","l":"1.00","v":"0","n":0,"x":{closed},"q":"0","V":"0","Q":"0","B":"0"}}}}}}"#
    )
}

fn depth(first: u64, last: u64) -> String {
    depth_of("btcusdt@depth@100ms", first, last)
}

fn depth_of(stream: &str, first: u64, last: u64) -> String {
    let time = now_ms();
    format!(
        r#"{{"stream":"{stream}","data":{{"e":"depthUpdate","E":{time},"s":"BTCUSDT","U":{first},"u":{last},"b":[["1.00","1"]],"a":[]}}}}"#
    )
}

/// Serve `events` on the first connection and keep it open.
async fn serve(events: Vec<String>) -> String {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        for event in events {
            socket.send(Message::Text(event.into())).await.unwrap();
        }
        while let Some(Ok(_)) = socket.next().await {}
    });
    url
}

/// The value of one line of `/metrics`, such as `trade_id_gaps_total{...}`.
fn value(metrics: &str, name: &str) -> f64 {
    let line = metrics.lines().find(|line| line.starts_with(&format!("{name} ")));
    let line = line.unwrap_or_else(|| panic!("no {name} in {metrics}"));
    line.rsplit(' ').next().unwrap().parse().unwrap()
}

#[tokio::test]
async fn counts_gaps_inside_a_connection_and_across_a_reconnect() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let counter = connections.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let number = counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut socket = accept_async(stream).await.unwrap();
                let events = match number {
                    // Trades 4 and 5 are missing.
                    0 => vec![trade(1), trade(2), trade(3), depth(1, 2), depth(3, 4), trade(6)],
                    // Trades 7 to 9 and updates 5 to 9 are lost over the reconnect.
                    1 => vec![trade(10), depth(10, 12), trade(11), depth(13, 13)],
                    _ => vec![],
                };
                for event in events {
                    socket.send(Message::Text(event.into())).await.unwrap();
                }
                if number == 0 {
                    let _ = socket.close(None).await;
                }
                while let Some(Ok(_)) = socket.next().await {}
            });
        }
    });

    let mut collector =
        Collector::start("continuity", &url, &[("COLLECTOR__RECONNECT_BASE_DELAY_MS", "100")]);
    collector.wait_for_messages(10, Duration::from_secs(15)).await;
    assert_eq!(connections.load(Ordering::SeqCst), 2);

    let metrics = collector.metrics().await.unwrap();
    let trades = r#"{across_reconnect="false",symbol="BTCUSDT"}"#;
    let trades_reconnect = r#"{across_reconnect="true",symbol="BTCUSDT"}"#;
    let depth = r#"{across_reconnect="false",stream="btcusdt@depth@100ms"}"#;
    let depth_reconnect = r#"{across_reconnect="true",stream="btcusdt@depth@100ms"}"#;
    for (name, labels, expected) in [
        ("trade_id_gaps_total", trades, 1.0),
        ("trade_ids_missed_total", trades, 2.0),
        ("trade_id_gaps_total", trades_reconnect, 1.0),
        ("trade_ids_missed_total", trades_reconnect, 3.0),
        ("depth_update_gaps_total", depth, 0.0),
        ("depth_update_ids_missed_total", depth, 0.0),
        ("depth_update_gaps_total", depth_reconnect, 1.0),
        ("depth_update_ids_missed_total", depth_reconnect, 5.0),
        // Configured but never sent: shown as 0.
        ("trade_id_gaps_total", r#"{across_reconnect="false",symbol="ETHUSDT"}"#, 0.0),
    ] {
        assert_eq!(value(&metrics, &format!("{name}{labels}")), expected, "{name}{labels}");
    }

    // Every event was received within a minute of its event time.
    assert_eq!(value(&metrics, r#"receive_lag_seconds_count{kind="trade"}"#), 6.0);
    assert_eq!(value(&metrics, r#"receive_lag_seconds_count{kind="depth"}"#), 4.0);
    assert_eq!(value(&metrics, r#"receive_lag_seconds_bucket{kind="trade",le="60"}"#), 6.0);

    let log = collector.log();
    for line in [
        "Gap in trades of BTCUSDT: 2 trade ids missing, 4 to 5",
        "Gap in trades of BTCUSDT after a reconnect: 3 trade ids missing, 7 to 9",
        "Gap in order-book updates of btcusdt@depth@100ms after a reconnect: 5 update ids missing, 5 to 9",
    ] {
        assert!(log.contains(line), "{line}\n{log}");
    }
    assert_eq!(log.matches("Gap in").count(), 3, "{log}");
}

#[tokio::test]
#[allow(clippy::result_large_err)] // the handshake callback's type is fixed
async fn reads_only_the_configured_streams() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (path_sender, path) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut path_sender = Some(path_sender);
        let callback = |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
                        response| {
            let _ = path_sender.take().unwrap().send(request.uri().to_string());
            Ok(response)
        };
        let mut socket = tokio_tungstenite::accept_hdr_async(stream, callback).await.unwrap();
        while let Some(Ok(_)) = socket.next().await {}
    });

    let env = [("COLLECTOR__SYMBOLS", "ethusdt,BTCUSDT"), ("COLLECTOR__STREAMS", "trade,depth")];
    let mut collector = Collector::start("streams", &url, &env);
    let path = tokio::time::timeout(Duration::from_secs(10), path).await.unwrap().unwrap();
    assert_eq!(path, "/stream?streams=ethusdt@trade/ethusdt@depth/btcusdt@trade/btcusdt@depth");

    let metrics = collector.metrics().await.unwrap();
    assert!(metrics
        .contains(r#"depth_update_gaps_total{across_reconnect="false",stream="ethusdt@depth"} 0"#));
    assert!(!metrics.contains("@depth@100ms"), "{metrics}");
    assert!(!metrics.contains("aggTrade"), "{metrics}");
    assert_eq!(collector.exit_status(), None);
}

#[tokio::test]
#[allow(clippy::result_large_err)] // the handshake callback's type is fixed
async fn follows_aggregate_trades_and_reads_candles() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (path_sender, path) = tokio::sync::oneshot::channel();
    let events = vec![
        // Not asked for: skipped.
        agg_trade_of("XRPUSDT", 1),
        // Aggregate trade 3 is missing.
        agg_trade(1),
        agg_trade(2),
        agg_trade(4),
        // A candle before and when it closes: not checked for gaps.
        kline(false, 1),
        kline(true, 0),
    ];
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut path_sender = Some(path_sender);
        let callback = |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
                        response| {
            let _ = path_sender.take().unwrap().send(request.uri().to_string());
            Ok(response)
        };
        let mut socket = tokio_tungstenite::accept_hdr_async(stream, callback).await.unwrap();
        for event in events {
            socket.send(Message::Text(event.into())).await.unwrap();
        }
        while let Some(Ok(_)) = socket.next().await {}
    });

    // Binance reads only aggTrade and kline_1m spelled so; the settings may use any case.
    let env = [("COLLECTOR__SYMBOLS", "btcusdt"), ("COLLECTOR__STREAMS", "AGGTRADE,Kline_1m")];
    let mut collector = Collector::start("agg-trades", &url, &env);
    let path = tokio::time::timeout(Duration::from_secs(10), path).await.unwrap().unwrap();
    assert_eq!(path, "/stream?streams=btcusdt@aggTrade/btcusdt@kline_1m");
    collector.wait_for_messages(6, Duration::from_secs(15)).await;

    let metrics = collector.metrics().await.unwrap();
    let agg_trades = r#"{across_reconnect="false",symbol="BTCUSDT"}"#;
    for (name, labels, expected) in [
        ("agg_trade_id_gaps_total", agg_trades, 1.0),
        ("agg_trade_ids_missed_total", agg_trades, 1.0),
        ("events_not_checked_total", r#"{kind="aggTrade",reason="unexpected_stream"}"#, 1.0),
        ("id_resets_total", r#"{kind="aggTrade"}"#, 0.0),
        ("receive_lag_seconds_count", r#"{kind="aggTrade"}"#, 4.0),
        ("receive_lag_seconds_count", r#"{kind="kline"}"#, 2.0),
    ] {
        assert_eq!(value(&metrics, &format!("{name}{labels}")), expected, "{name}{labels}");
    }
    // Neither trades nor order-book updates are read, and candles add no labels.
    for start in ["trade_id_gaps_total{", "depth_update_gaps_total{"] {
        assert!(!metrics.lines().any(|line| line.starts_with(start)), "{metrics}");
    }
    assert!(!metrics.contains("kline_1m"), "{metrics}");

    let log = collector.log();
    for line in [
        "Gap in aggregate trades of BTCUSDT: 1 aggregate trade ids missing, 3 to 3",
        r#"Not checked for gaps: aggTrade event for "XRPUSDT", which was not asked for"#,
    ] {
        assert!(log.contains(line), "{line}\n{log}");
    }
    assert_eq!(log.matches("Gap in").count(), 1, "{log}");
}

#[tokio::test]
async fn follows_only_the_streams_it_asked_for_and_survives_wrong_ids() {
    let events = vec![
        // Not asked for: skipped, and no new label in /metrics.
        trade_of("XRPUSDT", 1),
        trade_of("XRPUSDT", 50),
        depth_of("xrpusdt@depth@100ms", 1, 2),
        depth_of("xrpusdt@depth@100ms", 10, 12),
        // One wrong id, then the real ones go on, with trade 5 missing.
        trade(1),
        trade(u64::MAX),
        trade(2),
        trade(3),
        trade(4),
        trade(6),
        // An update whose first id is after its last: skipped, not a gap.
        depth(1, 2),
        depth(20, 10),
        depth(3, 3),
    ];
    let url = serve(events).await;
    let mut collector = Collector::start("unexpected", &url, &[]);
    collector.wait_for_messages(13, Duration::from_secs(15)).await;

    let metrics = collector.metrics().await.unwrap();
    assert!(!metrics.contains("XRPUSDT") && !metrics.contains("xrpusdt"), "{metrics}");
    let trades = r#"{across_reconnect="false",symbol="BTCUSDT"}"#;
    let depth = r#"{across_reconnect="false",stream="btcusdt@depth@100ms"}"#;
    for (name, labels, expected) in [
        ("events_not_checked_total", r#"{kind="trade",reason="unexpected_stream"}"#, 2.0),
        ("events_not_checked_total", r#"{kind="depth",reason="unexpected_stream"}"#, 2.0),
        ("events_not_checked_total", r#"{kind="depth",reason="first_id_after_last"}"#, 1.0),
        ("events_not_checked_total", r#"{kind="trade",reason="first_id_after_last"}"#, 0.0),
        ("id_resets_total", r#"{kind="trade"}"#, 2.0),
        ("id_resets_total", r#"{kind="depth"}"#, 0.0),
        ("trade_id_gaps_total", trades, 1.0),
        ("trade_ids_missed_total", trades, 1.0),
        ("depth_update_gaps_total", depth, 0.0),
        ("depth_update_ids_missed_total", depth, 0.0),
    ] {
        assert_eq!(value(&metrics, &format!("{name}{labels}")), expected, "{name}{labels}");
    }

    let log = collector.log();
    for line in [
        r#"Not checked for gaps: trade event for "XRPUSDT", which was not asked for"#,
        r#"Not checked for gaps: order-book update of "btcusdt@depth@100ms" whose first id is after its last"#,
        "Trade ids of BTCUSDT jumped from 1 to 18446744073709551615, too far for a gap",
        "Trade ids of BTCUSDT jumped from 18446744073709551615 to 2, too far for a gap",
        "Gap in trades of BTCUSDT: 1 trade ids missing, 5 to 5",
    ] {
        assert!(
            log.contains(line),
            "{line}
{log}"
        );
    }
    assert_eq!(log.matches("Gap in").count(), 1, "{log}");
}
