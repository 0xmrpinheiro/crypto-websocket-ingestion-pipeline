//! The processor with a mock Kafka broker and a real PostgreSQL server. They run
//! together with the tests in `storage.rs`.

mod common;

use common::{agg_trade, execute, kline, order_book, text, trade, with_database};
use crypto_processor::{store, Processor, ProcessorConfig};
use crypto_shared::{Metrics, NormalizedMessage};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Headers, Message, OwnedMessage};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{DefaultProducerContext, FutureProducer, FutureRecord};
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use rdkafka::{Offset, TopicPartitionList};
use sqlx::postgres::PgPool;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const TRADES: &str = "crypto.trades";
const AGG_TRADES: &str = "crypto.agg_trades";
const ORDER_BOOKS: &str = "crypto.order_books";
const KLINES: &str = "crypto.klines";
const DLQ: &str = "crypto.dlq";

struct Kafka {
    cluster: MockCluster<'static, DefaultProducerContext>,
    producer: FutureProducer,
}

impl Kafka {
    fn start(partitions: i32) -> Self {
        let cluster = MockCluster::new(1).unwrap();
        for topic in [ORDER_BOOKS, TRADES, AGG_TRADES, KLINES, DLQ] {
            cluster.create_topic(topic, partitions, 1).unwrap();
        }
        let producer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("message.max.bytes", "3000000")
            .create()
            .unwrap();
        Self { cluster, producer }
    }

    fn consumer(&self, group: &str) -> BaseConsumer {
        ClientConfig::new()
            .set("bootstrap.servers", self.cluster.bootstrap_servers())
            .set("group.id", group)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .create()
            .unwrap()
    }

    async fn send(&self, partition: i32, key: &str, payload: &[u8]) {
        let record = FutureRecord::to(TRADES).partition(partition).key(key).payload(payload);
        self.producer.send(record, Duration::from_secs(5)).await.unwrap();
    }

    /// Sends `message` to `topic` as the collector does.
    async fn send_to(&self, topic: &str, message: &NormalizedMessage) {
        let payload = serde_json::to_vec(message).unwrap();
        let record = FutureRecord::to(topic).key(message.stream_id()).payload(&payload);
        self.producer.send(record, Duration::from_secs(5)).await.unwrap();
    }

    async fn send_trades(&self, partition: i32, ids: std::ops::Range<u64>) {
        let mut queued = Vec::new();
        for id in ids {
            let payload = serde_json::to_vec(&trade("GOOD", id)).unwrap();
            let record = FutureRecord::to(TRADES).partition(partition).key("k").payload(&payload);
            queued.push(self.producer.send_result(record).map_err(|(error, _)| error).unwrap());
        }
        for delivery in queued {
            delivery.await.unwrap().unwrap();
        }
    }

    /// Where the processor's group continues on partition 0, if it has committed.
    fn committed(&self) -> Option<i64> {
        let mut wanted = TopicPartitionList::new();
        wanted.add_partition(TRADES, 0);
        let consumer = self.consumer("crypto-processor");
        let offsets = consumer.committed_offsets(wanted, Duration::from_secs(10)).unwrap();
        match offsets.elements()[0].offset() {
            Offset::Offset(offset) => Some(offset),
            _ => None,
        }
    }

    /// Everything in the DLQ, where nothing new may arrive any more.
    fn dlq(&self) -> Vec<OwnedMessage> {
        let consumer = self.consumer("test");
        let mut all = TopicPartitionList::new();
        all.add_partition_offset(DLQ, 0, Offset::Beginning).unwrap();
        consumer.assign(&all).unwrap();
        let mut messages = Vec::new();
        while let Some(message) = consumer.poll(Duration::from_secs(5)) {
            messages.push(message.unwrap().detach());
        }
        messages
    }
}

struct Running {
    metrics: Metrics,
    stop: oneshot::Sender<()>,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Running {
    async fn start(kafka: &Kafka, url: &str) -> Self {
        let config = ProcessorConfig {
            kafka_brokers: vec![kafka.cluster.bootstrap_servers()],
            kafka_topic_order_books: ORDER_BOOKS.to_string(),
            kafka_topic_trades: TRADES.to_string(),
            kafka_topic_agg_trades: AGG_TRADES.to_string(),
            kafka_topic_klines: KLINES.to_string(),
            kafka_topic_dlq: DLQ.to_string(),
            postgres_url: url.to_string(),
            metrics_port: 0,
            batch_size: 10,
            log_level: "info".to_string(),
        };
        let metrics = Metrics::new().unwrap();
        let processor = Processor::new(config, metrics.clone()).await.unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(processor.run(async {
            let _ = stopped.await;
        }));
        Self { metrics, stop, task }
    }

    async fn wait_for_messages(&self, count: u64) {
        wait_for("messages read", async || self.metrics.messages_processed.get() >= count).await;
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap().unwrap();
    }
}

async fn wait_for(what: &str, condition: impl AsyncFn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(120);
    while !condition().await {
        assert!(Instant::now() < deadline, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_rows(pool: &PgPool, count: &str) {
    let rows = "SELECT count(*)::text FROM trades";
    wait_for("rows stored", async || text(pool, rows).await == count).await;
}

/// Without its table the processor gets an error that could go away.
const BREAK: &str = "ALTER TABLE trades RENAME TO gone";
const REPAIR: &str = "ALTER TABLE gone RENAME TO trades";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn commits_only_what_is_stored() {
    with_database("processor_test_commits", |url| async move {
        let kafka = Kafka::start(1);
        let pool = store::connect(&url).await.unwrap();
        execute(&pool, BREAK).await;
        kafka.send_trades(0, 0..3).await;

        let processor = Running::start(&kafka, &url).await;
        processor.wait_for_messages(3).await;
        // Automatic commits would happen every 5 seconds.
        tokio::time::sleep(Duration::from_secs(7)).await;
        assert!(processor.metrics.unstored_for() >= Duration::from_secs(6));
        assert_eq!(kafka.committed(), None);
        processor.stop().await;
        assert_eq!(kafka.committed(), None);

        execute(&pool, REPAIR).await;
        let processor = Running::start(&kafka, &url).await;
        wait_for_rows(&pool, "3").await;
        wait_for("committed", async || kafka.committed() == Some(3)).await;
        assert_eq!(processor.metrics.unstored_for(), Duration::ZERO);
        processor.stop().await;
        pool.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn stores_what_is_left_when_it_stops() {
    with_database("processor_test_stop", |url| async move {
        let kafka = Kafka::start(1);
        let pool = store::connect(&url).await.unwrap();
        let mut lock = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE trades").execute(&mut *lock).await.unwrap();
        kafka.send_trades(0, 0..3).await;
        let processor = Running::start(&kafka, &url).await;
        let waiting = "SELECT count(*)::text FROM pg_stat_activity
                       WHERE wait_event_type = 'Lock' AND datname = current_database()";
        wait_for("insert waits", async || text(&pool, waiting).await == "1").await;

        let stopping = tokio::spawn(processor.stop());
        tokio::time::sleep(Duration::from_millis(500)).await;
        lock.rollback().await.unwrap();
        stopping.await.unwrap();

        assert_eq!(text(&pool, "SELECT count(*)::text FROM trades").await, "3");
        assert_eq!(kafka.committed(), Some(3));
        pool.close().await;
    })
    .await;
}

fn header<'a>(message: &'a OwnedMessage, key: &str) -> &'a str {
    let headers = message.headers().expect("headers");
    let header = headers.iter().find(|header| header.key == key).expect(key);
    std::str::from_utf8(header.value.unwrap()).unwrap()
}

fn with_price(price: &str) -> Vec<u8> {
    let NormalizedMessage::Trade(mut message) = trade("BAD", 1) else { unreachable!() };
    message.price = price.to_string();
    serde_json::to_vec(&NormalizedMessage::Trade(message)).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn sends_bad_messages_to_the_dlq() {
    with_database("processor_test_dlq", |url| async move {
        let kafka = Kafka::start(1);
        let pool = store::connect(&url).await.unwrap();
        kafka.send(0, "first", &with_price("abc")).await;
        kafka.send(0, "huge reason", &with_price(&"x".repeat(600_000))).await;
        kafka.send(0, "huge message", &with_price(&"y".repeat(1_200_000))).await;
        // Refused by PostgreSQL, not by the checks before it.
        kafka.send(0, "nul", &serde_json::to_vec(&trade("NUL\0", 1)).unwrap()).await;
        kafka.send_trades(0, 0..1).await;
        let processor = Running::start(&kafka, &url).await;
        wait_for_rows(&pool, "1").await;
        wait_for("committed", async || kafka.committed() == Some(5)).await;
        processor.stop().await;

        let dlq = kafka.dlq();
        let from = |offset: usize| {
            let source = format!("{TRADES}/0/{offset}");
            let found = dlq.iter().find(|message| header(message, "source") == source);
            found.unwrap_or_else(|| panic!("{source} is not in the DLQ"))
        };
        let first = from(0);
        assert_eq!(first.key().unwrap(), b"first");
        assert_eq!(first.payload().unwrap(), with_price("abc"));
        assert_eq!(header(first, "error"), r#"price "abc" is not a plain decimal number"#);

        let huge_reason = from(1);
        assert!(huge_reason.payload().unwrap() == with_price(&"x".repeat(600_000)));
        assert!(header(huge_reason, "error").len() <= 1000);

        let stub = from(2);
        assert_eq!(stub.payload().unwrap(), &with_price(&"y".repeat(1_200_000))[..1000]);
        assert!(header(stub, "error").starts_with("start of a message of 12"));

        assert_eq!(from(3).key().unwrap(), b"nul");
        assert!(header(from(3), "error").contains("invalid byte sequence"));
        pool.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn repeats_a_message_that_the_dlq_refused() {
    with_database("processor_test_refused", |url| async move {
        let kafka = Kafka::start(1);
        kafka.send(0, "k", &with_price("abc")).await;
        let refused = [RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED];
        kafka.cluster.request_errors(RDKafkaApiKey::Produce, &refused);

        let processor = Running::start(&kafka, &url).await;
        wait_for("committed", async || kafka.committed() == Some(1)).await;
        processor.stop().await;

        assert_eq!(kafka.dlq().len(), 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn does_not_repeat_what_the_dlq_confirmed() {
    with_database("processor_test_confirmed", |url| async move {
        let kafka = Kafka::start(1);
        for _ in 0..3 {
            kafka.send(0, "k", &with_price("abc")).await;
        }
        // The first is accepted, the second is refused once.
        let answers = [
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        ];
        kafka.cluster.request_errors(RDKafkaApiKey::Produce, &answers);

        let processor = Running::start(&kafka, &url).await;
        wait_for("committed", async || kafka.committed() == Some(3)).await;
        processor.stop().await;

        let sources: Vec<_> =
            kafka.dlq().iter().map(|message| header(message, "source").to_string()).collect();
        assert_eq!(sources.len(), 3, "{sources:?}");
    })
    .await;
}

/// A partition that another member had in between must not stay paused.
/// Takes two minutes: the mock broker needs 44 seconds for each rebalance.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn reads_on_after_a_rebalance_during_an_outage() {
    with_database("processor_test_rebalance", |url| async move {
        let kafka = Kafka::start(2);
        let pool = store::connect(&url).await.unwrap();
        execute(&pool, BREAK).await;
        kafka.send_trades(0, 0..1000).await;
        kafka.send_trades(1, 1000..2000).await;
        let processor = Running::start(&kafka, &url).await;
        processor.wait_for_messages(100).await;

        let other = kafka.consumer("crypto-processor");
        other.subscribe(&[TRADES]).unwrap();
        wait_for("other member has a partition", async || {
            let _ = other.poll(Duration::from_millis(100));
            other.assignment().unwrap().count() > 0
        })
        .await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let read = processor.metrics.messages_processed.get();
        assert!(read < 300, "reading must stay paused, but {read} were read");

        execute(&pool, REPAIR).await;
        wait_for("database used again", async || {
            let _ = other.poll(Duration::from_millis(100));
            text(&pool, "SELECT count(*)::text FROM trades").await != "0"
        })
        .await;
        drop(other);

        wait_for_rows(&pool, "2000").await;
        processor.stop().await;
        pool.close().await;
    })
    .await;
}

/// How many events of this kind went into `store_lag_seconds`.
fn store_lag_count(metrics: &Metrics, kind: &str) -> u64 {
    let text = prometheus::TextEncoder::new().encode_to_string(&metrics.registry().gather());
    let start = format!("store_lag_seconds_count{{kind=\"{kind}\"}} ");
    let line = text.unwrap().lines().find_map(|line| line.strip_prefix(&start).map(str::to_string));
    line.map_or(0, |count| count.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn store_lag_counts_only_new_rows() {
    with_database("processor_test_store_lag", |url| async move {
        let kafka = Kafka::start(1);
        let pool = store::connect(&url).await.unwrap();
        let payload = serde_json::to_vec(&trade("GOOD", 7)).unwrap();
        let processor = Running::start(&kafka, &url).await;

        kafka.send(0, "k", &payload).await;
        wait_for("committed", async || kafka.committed() == Some(1)).await;
        assert_eq!(store_lag_count(&processor.metrics, "trade"), 1);

        // The same event again, twice: once already stored, once a copy in the batch.
        kafka.send(0, "k", &payload).await;
        kafka.send(0, "k", &payload).await;
        wait_for("committed", async || kafka.committed() == Some(3)).await;
        assert_eq!(text(&pool, "SELECT count(*)::text FROM trades").await, "1");
        assert_eq!(store_lag_count(&processor.metrics, "trade"), 1);
        assert_eq!(store_lag_count(&processor.metrics, "depth"), 0);

        processor.stop().await;
        pool.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL in TEST_DATABASE_URL"]
async fn stores_each_kind_in_its_table_and_only_closed_klines() {
    with_database("processor_test_kinds", |url| async move {
        let kafka = Kafka::start(1);
        let pool = store::connect(&url).await.unwrap();
        let minute = 1759999980000;
        kafka.send_to(TRADES, &trade("KINDS", 1)).await;
        kafka.send_to(AGG_TRADES, &agg_trade("KINDS", 1)).await;
        kafka.send_to(ORDER_BOOKS, &order_book("kinds@depth", 1)).await;
        // Binance sends a candle as it changes, then once more when it closes.
        kafka.send_to(KLINES, &kline("KINDS", minute, 40, false)).await;
        kafka.send_to(KLINES, &kline("KINDS", minute, 43, true)).await;
        kafka.send_to(KLINES, &kline("KINDS", minute + 60_000, 2, false)).await;

        let processor = Running::start(&kafka, &url).await;
        processor.wait_for_messages(6).await;
        let rows = "SELECT concat_ws('|', (SELECT count(*) FROM trades),
                        (SELECT count(*) FROM agg_trades), (SELECT count(*) FROM order_books),
                        (SELECT string_agg(trade_count::text, ',') FROM klines))";
        wait_for("rows stored", async || text(&pool, rows).await == "1|1|1|43").await;
        for (kind, count) in [("trade", 1), ("aggTrade", 1), ("depth", 1), ("kline", 1)] {
            assert_eq!(store_lag_count(&processor.metrics, kind), count, "{kind}");
        }
        processor.stop().await;
        pool.close().await;
    })
    .await;
}
