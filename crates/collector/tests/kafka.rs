//! What the collector sends to Kafka, seen by a mock broker.

mod common;

use common::{Collector, TRADE};
use futures::{SinkExt, StreamExt};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Message, OwnedMessage};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use rdkafka::{Offset, TopicPartitionList};
use std::net::Ipv4Addr;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite};

const DEPTH: &str = include_str!("../../../fixtures/binance-depth.json");

fn kafka() -> MockCluster<'static, DefaultProducerContext> {
    let cluster = MockCluster::new(1).unwrap();
    for topic in ["crypto.order_books", "crypto.trades"] {
        cluster.create_topic(topic, 1, 1).unwrap();
    }
    cluster
}

/// A WebSocket server that sends `events` on every connection. Returns its URL.
async fn server(events: Vec<String>) -> String {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let events = events.clone();
            tokio::spawn(async move {
                let mut socket = accept_async(stream).await.unwrap();
                for event in events {
                    socket.send(tungstenite::Message::Text(event.into())).await.unwrap();
                }
                while let Some(Ok(_)) = socket.next().await {}
            });
        }
    });
    url
}

/// Reads a topic until nothing arrives for a while.
fn read(kafka: &MockCluster<'static, DefaultProducerContext>, topic: &str) -> Vec<OwnedMessage> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", kafka.bootstrap_servers())
        .set("group.id", "test")
        .create()
        .unwrap();
    let mut all = TopicPartitionList::new();
    all.add_partition_offset(topic, 0, Offset::Beginning).unwrap();
    consumer.assign(&all).unwrap();
    let mut messages = Vec::new();
    while let Some(message) = consumer.poll(Duration::from_secs(5)) {
        messages.push(message.unwrap().detach());
    }
    messages
}

#[tokio::test]
async fn sends_each_event_to_its_topic_under_its_stream() {
    let kafka = kafka();
    let url = server(vec![TRADE.trim().into(), DEPTH.trim().into()]).await;
    let env = [("COLLECTOR__KAFKA_BROKERS", kafka.bootstrap_servers())];
    let env = env.each_ref().map(|(name, value)| (*name, value.as_str()));
    let mut collector = Collector::start("kafka-topics", &url, &env);
    collector.wait_for_messages(2, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    for (topic, key, kind) in [
        ("crypto.trades", "btcusdt@trade", r#"{"Trade":"#),
        ("crypto.order_books", "btcusdt@depth@100ms", r#"{"OrderBook":"#),
    ] {
        let messages = read(&kafka, topic);
        assert_eq!(messages.len(), 1, "{topic}");
        assert_eq!(messages[0].key().unwrap(), key.as_bytes());
        assert!(messages[0].payload().unwrap().starts_with(kind.as_bytes()), "{topic}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn sends_queued_events_before_it_stops() {
    let kafka = kafka();
    // Slow enough that nothing is sent yet when the collector has to stop.
    kafka.broker_round_trip_time(1, Duration::from_millis(400)).unwrap();
    let events = (1..=50).map(|id| TRADE.trim().replace("424242", &id.to_string())).collect();
    let url = server(events).await;
    let env = [("COLLECTOR__KAFKA_BROKERS", kafka.bootstrap_servers())];
    let env = env.each_ref().map(|(name, value)| (*name, value.as_str()));
    let mut collector = Collector::start("kafka-stop", &url, &env);
    collector.wait_for_messages(50, Duration::from_secs(10)).await;

    assert!(collector.terminate().success());

    assert_eq!(read(&kafka, "crypto.trades").len(), 50);
}

#[cfg(unix)]
#[tokio::test]
async fn stops_in_time_when_kafka_does_not_answer() {
    let kafka = kafka();
    let events = (1..=50).map(|id| TRADE.trim().replace("424242", &id.to_string())).collect();
    let url = server(events).await;
    let env = [("COLLECTOR__KAFKA_BROKERS", kafka.bootstrap_servers())];
    let env = env.each_ref().map(|(name, value)| (*name, value.as_str()));
    kafka.broker_round_trip_time(1, Duration::from_secs(40)).unwrap();
    let mut collector = Collector::start("kafka-silent", &url, &env);
    collector.wait_for_messages(50, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    let start = std::time::Instant::now();
    assert!(collector.terminate().success());

    assert!(start.elapsed() < Duration::from_secs(10), "took {:?}", start.elapsed());
    let log = collector.log();
    assert!(log.contains("50 messages were not sent"), "{log}");
}
