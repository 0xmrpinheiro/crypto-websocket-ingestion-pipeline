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
no event is lost or stored twice. It cleans up its own containers and volumes.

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

## What can be lost

- **Binance to Kafka is best effort.** Events sent while the collector is
  disconnected are missed and not fetched later.
- **Kafka to PostgreSQL delivers every event at least once and stores it once**, as
  long as Kafka still holds it. The processor marks messages as read only after the
  database has stored them. After a crash it may read some again; unique indexes
  skip the copies.
- **Messages that cannot be stored** (bad JSON, a price that is not a number) go to
  the Kafka topic `crypto.dlq` with an `error` header.

The processor updates the database schema when it starts. The first start on a
database from an earlier version deletes duplicate rows and keeps the oldest copy,
turns prices and quantities into numbers, and adds an `event_time` column.

## Development

```sh
cargo test --locked --workspace
TEST_DATABASE_URL=postgresql://postgres:password@localhost:5432/postgres \
    cargo test --locked -p crypto-processor --test storage -- --ignored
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