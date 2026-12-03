//! How the collector handles its WebSocket connection, seen from the server.

mod common;

use common::{Collector, TRADE};
use futures::{SinkExt, StreamExt};
use std::future::Future;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{accept_async, tungstenite::Message, WebSocketStream};

/// Start a server that runs `handle` on every connection. Returns its URL and the
/// number of connections.
async fn server<F>(
    handle: impl Fn(WebSocketStream<TcpStream>) -> F + Send + 'static,
) -> (String, Arc<AtomicUsize>)
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let counter = connections.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            counter.fetch_add(1, Ordering::SeqCst);
            if let Ok(socket) = accept_async(stream).await {
                tokio::spawn(handle(socket));
            }
        }
    });
    (url, connections)
}

async fn stay_open(mut socket: WebSocketStream<TcpStream>) {
    while let Some(Ok(_)) = socket.next().await {}
}

async fn wait_for_connections(connections: &AtomicUsize, count: usize, limit: Duration) {
    let deadline = Instant::now() + limit;
    while connections.load(Ordering::SeqCst) < count {
        assert!(Instant::now() < deadline, "fewer than {count} connections in {limit:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn waits_longer_before_each_reconnect() {
    let (url, connections) = server(|mut socket| async move {
        let _ = socket.close(None).await;
    })
    .await;
    let _collector = Collector::start("backoff", &url, &[]);

    wait_for_connections(&connections, 1, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(5)).await;

    // At 0 s, 1 s and 3 s. The next one follows at 7 s.
    let count = connections.load(Ordering::SeqCst);
    assert!((2..=3).contains(&count), "{count} connections in 5 s");
}

#[tokio::test]
async fn reconnects_when_the_server_goes_silent() {
    let (url, connections) = server(stay_open).await;
    let _collector = Collector::start("silent", &url, &[("COLLECTOR__STALE_AFTER_MS", "500")]);

    wait_for_connections(&connections, 2, Duration::from_secs(10)).await;
}

#[tokio::test]
async fn keeps_reading_while_kafka_is_down() {
    let (url, connections) = server(|mut socket| async move {
        for id in 1..=50 {
            let trade = TRADE.trim().replace("424242", &id.to_string());
            let _ = socket.send(Message::Text(trade)).await;
        }
        stay_open(socket).await;
    })
    .await;
    let mut collector = Collector::start("kafka-down", &url, &[]);

    collector.wait_for_messages(50, Duration::from_secs(10)).await;
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn accepts_a_resent_event_that_kafka_never_confirmed() {
    let (url, _) = server(|mut socket| async move {
        let _ = socket.send(Message::Text(TRADE.trim().into())).await;
        let _ = socket.close(None).await;
    })
    .await;
    let mut collector =
        Collector::start("resent", &url, &[("COLLECTOR__RECONNECT_BASE_DELAY_MS", "100")]);

    collector.wait_for_messages(2, Duration::from_secs(15)).await;
}

#[tokio::test]
async fn does_not_log_payloads_at_info() {
    let (url, _) = server(|mut socket| async move {
        let _ = socket.send(Message::Text(TRADE.trim().into())).await;
        stay_open(socket).await;
    })
    .await;
    let mut collector = Collector::start("payloads", &url, &[]);

    collector.wait_for_messages(1, Duration::from_secs(10)).await;
    let log = collector.log();
    assert!(log.contains("WebSocket connection established"), "{log}");
    assert!(!log.contains("65000.00"), "{log}");
}
