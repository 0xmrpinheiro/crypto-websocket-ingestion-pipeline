//! The trade backfill of the running collector, against a fake Binance REST API. No
//! Kafka is needed.

mod common;

use axum::extract::{Query, State};
use axum::routing::get;
use axum::{Json, Router};
use common::Collector;
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn trade(id: u64) -> String {
    let time = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
    format!(
        r#"{{"stream":"btcusdt@trade","data":{{"e":"trade","E":{time},"s":"BTCUSDT","t":{id},"p":"1.00","q":"1.0","T":{time},"m":true}}}}"#
    )
}

/// Serve `events` on the first connection and keep it open.
async fn websocket(events: Vec<String>) -> String {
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

/// (`symbol`, `fromId`, `limit`) of each request.
type Requests = Arc<Mutex<Vec<(String, u64, u64)>>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Params {
    symbol: String,
    from_id: u64,
    limit: u64,
}

async fn historical_trades(
    State(requests): State<Requests>,
    Query(params): Query<Params>,
) -> Json<Vec<serde_json::Value>> {
    requests.lock().unwrap().push((params.symbol, params.from_id, params.limit));
    let trades = (params.from_id..params.from_id + params.limit)
        .map(|id| {
            serde_json::json!({"id": id, "price": "1.00", "qty": "1.0", "quoteQty": "1.0",
                               "time": 1760000000000_u64 + id, "isBuyerMaker": false,
                               "isBestMatch": true})
        })
        .collect();
    Json(trades)
}

/// A fake Binance REST API that has every trade id. Returns its URL.
async fn rest_api() -> (String, Requests) {
    let requests = Requests::default();
    let app = Router::new()
        .route("/api/v3/historicalTrades", get(historical_trades))
        .with_state(requests.clone());
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    (url, requests)
}

/// The value of one line of `/metrics`, such as `trades_backfilled_total{...}`.
fn value(metrics: &str, name: &str) -> f64 {
    let line = metrics.lines().find(|line| line.starts_with(&format!("{name} ")));
    let line = line.unwrap_or_else(|| panic!("no {name} in {metrics}"));
    line.rsplit(' ').next().unwrap().parse().unwrap()
}

const BACKFILLED: &str = r#"trades_backfilled_total{symbol="BTCUSDT"}"#;
const NOT_FILLED: &str = r#"trade_gaps_not_filled_total{symbol="BTCUSDT"}"#;

#[tokio::test]
async fn fetches_the_trades_of_a_hole() {
    // Trades 3 and 4 are missing, then 7 to 200006: too many to fetch.
    let events = [1, 2, 5, 6, 200_007].map(trade).to_vec();
    let url = websocket(events).await;
    let (rest_url, requests) = rest_api().await;
    let env = [
        ("COLLECTOR__SYMBOLS", "btcusdt"),
        ("COLLECTOR__STREAMS", "trade"),
        ("COLLECTOR__BACKFILL_TRADES", "true"),
        ("COLLECTOR__BINANCE_REST_URL", rest_url.as_str()),
    ];
    let mut collector = Collector::start("backfill", &url, &env);
    collector.wait_for_messages(5, Duration::from_secs(15)).await;

    let deadline = Instant::now() + Duration::from_secs(15);
    let metrics = loop {
        let metrics = collector.metrics().await.unwrap();
        if value(&metrics, BACKFILLED) == 2.0 {
            break metrics;
        }
        assert!(Instant::now() < deadline, "the hole was not filled: {}", collector.log());
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    assert_eq!(*requests.lock().unwrap(), [("BTCUSDT".to_string(), 3, 2)]);
    assert_eq!(value(&metrics, NOT_FILLED), 1.0);
    // Fetched trades are not counted as read from the WebSocket.
    assert_eq!(value(&metrics, "messages_processed_total"), 5.0);
    let log = collector.log();
    for line in [
        "Filled the gap in trades of BTCUSDT: 2 trades fetched, 3 to 4",
        "Gap in trades of BTCUSDT not filled, 7 to 200006: more than 100000 trades",
    ] {
        assert!(log.contains(line), "{line}\n{log}");
    }
}

#[tokio::test]
async fn is_off_by_default() {
    let url = websocket([1, 2, 5].map(trade).to_vec()).await;
    let (rest_url, requests) = rest_api().await;
    let env = [("COLLECTOR__STREAMS", "trade"), ("COLLECTOR__BINANCE_REST_URL", rest_url.as_str())];
    let mut collector = Collector::start("no-backfill", &url, &env);
    collector.wait_for_messages(3, Duration::from_secs(15)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert!(requests.lock().unwrap().is_empty());
    let metrics = collector.metrics().await.unwrap();
    let gaps = r#"trade_id_gaps_total{across_reconnect="false",symbol="BTCUSDT"}"#;
    assert_eq!(value(&metrics, gaps), 1.0);
    assert_eq!(value(&metrics, BACKFILLED), 0.0);
    assert_eq!(value(&metrics, NOT_FILLED), 0.0);
}
