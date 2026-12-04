# Crypto WebSocket Ingestion Pipeline

A Rust pipeline that takes Binance Spot trades and order-book deltas from a
WebSocket, publishes normalized events to Kafka, and writes them to PostgreSQL.
The Docker Compose demo replays two bundled events, so you can verify the full
pipeline without an exchange connection or API key.

```text
Local WebSocket replay or Binance Spot -> Rust collector -> Kafka -> Rust processor -> PostgreSQL
```

## Quick start: verify the pipeline locally

Use Docker with the Docker Compose plugin and Linux containers. The first build
downloads images and Rust dependencies; the replay itself uses no external feed.

```sh
git clone https://github.com/0xmrpinheiro/crypto-websocket-ingestion-pipeline.git
cd crypto-websocket-ingestion-pipeline
docker compose build collector
docker compose up -d --no-build
```

Allow a few seconds for the Kafka consumer to join, then query PostgreSQL:

```sh
docker compose exec -T postgres psql -U postgres -d crypto -Atc "SELECT symbol, trade_id, price, quantity, quote_quantity FROM trades WHERE stream_id = 'btcusdt@trade' AND trade_id = 424242"
docker compose exec -T postgres psql -U postgres -d crypto -Atc "SELECT symbol, first_update_id, final_update_id, bids->0->>'price', asks->0->>'quantity' FROM order_books WHERE stream_id = 'btcusdt@depth@100ms' AND final_update_id = 402"
```

On a fresh demo you should see:

```text
BTCUSDT|424242|65000.00|0.001|65
BTCUSDT|400|402|64999.00|0.021
```

The first row is a simulated trade, with `quote_quantity` calculated as price
times quantity. The second row is an order-book delta, not a full snapshot.
The exact sample inputs are in [`fixtures/`](fixtures/).

Run `docker compose logs collector processor` if the rows don't appear. Use
`docker compose down` to stop the demo and keep your data. To start fresh,
`docker compose down -v` also deletes the demo's Kafka and PostgreSQL volumes.
From a shell with Bash, `bash scripts/smoke_test.sh` runs the demo in a separate
Compose project on other host ports. It also restarts the processor, sends bad
messages, breaks the database connection and stops the programs, and checks that
none of these events is lost or stored twice. It cleans up its own containers and
volumes.

## Binance Spot and configuration

Compose defaults to the replay. For live public market data, copy
[`.env.example`](.env.example) to `.env` and uncomment
`COLLECTOR__BINANCE_BASE_URL` before starting the stack. The live endpoint must be
available from your location; CI runs only against the bundled replay.

- [`config/collector.toml`](config/collector.toml): symbols, Kafka topics and
  brokers, WebSocket URL, reconnect backoff, and metrics port.
- [`config/processor.toml`](config/processor.toml): Kafka brokers and topics,
  PostgreSQL URL, batch size, and metrics port.
- Environment variables override the files: `COLLECTOR__` or `PROCESSOR__` plus the
  setting name. Use comma-separated values for broker and symbol lists.
- Compose passes these variables on from your shell or `.env`, except
  `METRICS_PORT` and `TLS_CA_FILE`. Change the port on your machine with
  `POSTGRES_HOST_PORT`, `KAFKA_HOST_PORT`, `COLLECTOR_HOST_PORT` or
  `PROCESSOR_HOST_PORT`.
- `COLLECTOR__TLS_CA_FILE` names a PEM file with extra certificates to trust.

Prometheus-format metrics are served on `http://localhost:9090/metrics`
(collector) and `http://localhost:9091/metrics` (processor). Docker Compose
uses a single Kafka broker and local demo credentials. This is a development
stack, not a production deployment: it does not rebuild a full order book or
support multiple exchanges.

The processor's `/health` answers with status 503 when a message that it has read has
waited more than 60 seconds to be stored. It does not notice that Kafka is down, and it
does not answer while the database is being upgraded.

The programs refuse settings that cannot work: for example a delay of 0, a URL that is
not `ws://` or `wss://`, a symbol that is not a plain name, or an empty topic.

Restart the processor after you delete and recreate a Kafka topic. It does not notice
that the topic is a new one.

## What can be lost

- **Between Binance and Kafka, events can be lost.**
  - Events sent while the collector is stopped or disconnected are not fetched later.
  - An event that Kafka does not accept within 30 seconds is dropped. Up to 100,000
    events wait in memory. When that queue is full, each new event waits up to
    5 seconds for room and is then dropped.
  - Every dropped event counts in `errors_total`, and the log says how many there were.
- **Between Kafka and PostgreSQL, no event is lost while Kafka still holds it.** Each
  event is stored once, or goes to the topic `crypto.dlq` if it cannot be stored. Only
  then is it marked as read. After a crash the processor may read some events again,
  and the database skips the ones it already has. Two trades are the same when symbol
  and trade id match; two order-book updates when stream and final update id match. The
  first one is kept.
- **While PostgreSQL or `crypto.dlq` is not available**, the processor keeps trying. It
  stops reading from Kafka after about ten batches and goes on when it can.

Messages go to `crypto.dlq` when they cannot be stored: for example bad JSON, a price
that is not a number, or a name of more than 200 bytes.

- The `error` header says why. The `source` header says where the message came from:
  topic/partition/offset.
- A message that is too large for the topic is cut to its first 1000 bytes. The whole
  message stays at its `source` for as long as Kafka keeps it. The topic must accept
  messages of 4 KB, or the processor waits until it does.
- The same message can appear more than once, with the same `source`.

## Upgrading from an earlier version

**Back up the database first.** The first start can fail, and it deletes duplicates:

```sh
docker compose exec -T postgres pg_dump -U postgres crypto > backup.sql
```

The processor updates the database when it starts. From an earlier version it:

- deletes duplicate rows and keeps the oldest copy;
- turns prices and quantities into numbers, and adds an `event_time` column;
- moves rows that do not fit, unchanged, to the tables `trades_set_aside` and
  `order_books_set_aside`. Both are empty if all rows fit. A trade does not fit if its
  price or quantity is not a plain decimal number (for example empty, `1,5` or `NaN`)
  or is very long. A row of either kind does not fit if PostgreSQL cannot hold its time
  or if a name has more than 200 bytes. Prices inside order books are not checked;
- drops the table `dead_letter_queue`, which no version has used.

With millions of rows this takes a while, and Docker shows the processor as unhealthy
until it is done. Three million trades took about 30 seconds.

This is all or nothing. If it fails, for example because the disk is full or because
you made a view on these tables, the data stays as it was. The processor then stops and
logs the reason, and Compose starts it again and again until you fix that.

## Development

```sh
cargo test --locked --workspace
TEST_DATABASE_URL=postgresql://postgres:password@localhost:5432/postgres \
    cargo test --locked -p crypto-processor -- --ignored
```

The second command needs a running PostgreSQL server; it creates and drops its own
databases.

`Cargo.lock` lists two crates with known security advisories that are never built:
`rsa` (RUSTSEC-2023-0071) and `libsqlite3-sys` (RUSTSEC-2026-0459). They belong to the
MySQL and SQLite parts of sqlx, which this project does not use. To check that they
are not built, run `cargo tree -i rsa --target all`.

The container build runs the workspace tests. Native builds also need a C/C++
toolchain and CMake for `librdkafka`; on Windows, run Cargo from a Visual Studio
Developer Command Prompt with C++ build tools installed.

## License

[MIT](LICENSE)