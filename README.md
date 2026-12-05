# Crypto WebSocket Ingestion Pipeline

A Rust pipeline that takes Binance Spot trades and order-book deltas from a
WebSocket, publishes normalized events to Kafka, and writes them to PostgreSQL.
The Docker Compose demo replays two bundled events, so you can verify the full
pipeline without an exchange connection or API key.

```text
Local WebSocket replay or Binance Spot -> Rust collector -> Kafka -> Rust processor -> PostgreSQL
```

## Supported

- **Docker Compose with Linux containers** on Linux, macOS or Windows. CI runs the
  stack on Ubuntu. It was also run by hand on Windows 11 with Docker Desktop
  (Docker Engine 29, Compose v5). macOS is not tested.
- **Building outside Docker:** Rust 1.96, the version that CI and
  [`docker/Dockerfile`](docker/Dockerfile) use. CI builds and tests on Ubuntu
  only. See [Development](#development).

## What this is and is not

- It is a reference template: a small, tested example of a WebSocket to Kafka
  to PostgreSQL pipeline that you can read, run and change.
- Getting events from Binance into Kafka is best effort. Events can be lost on
  the way, for example while the collector is stopped or reconnecting. See
  [What can be lost](#what-can-be-lost).
- From Kafka into PostgreSQL it is at least once, and each event is stored once.
- It does not fetch an order-book snapshot over REST and does not rebuild the
  order book. Order-book rows are deltas. After a gap, nothing catches up.
- It reads one exchange (Binance Spot) and two streams per symbol (trades and
  order-book deltas).
- The Compose stack is for development: one Kafka broker, demo passwords, no
  authentication. It is not a production deployment.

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

The same commands work in Windows PowerShell.

The first row is a simulated trade, with `quote_quantity` calculated as price
times quantity. The second row is an order-book delta, not a full snapshot.
The exact sample inputs are in [`fixtures/`](fixtures/).

More example queries are in [`docs/queries.sql`](docs/queries.sql): the latest
trade per symbol, trades per minute, the order-book spread, gaps in trade ids,
and rows set aside by an upgrade. Each one shows its output for the replay. To
run them all:

```sh
docker compose exec -T postgres psql -U postgres -d crypto < docs/queries.sql
```

```powershell
Get-Content docs\queries.sql | docker compose exec -T postgres psql -U postgres -d crypto
```

Run `docker compose logs collector processor` if the rows don't appear. Use
`docker compose down` to stop the demo and keep your data. To start fresh,
`docker compose down -v` also deletes the demo's Kafka and PostgreSQL volumes.
From a shell with Bash, `bash scripts/smoke_test.sh` runs the demo in a separate
Compose project on other host ports. It also restarts the processor, sends bad
messages, breaks the database connection and stops the programs, and checks that
none of these events is lost or stored twice. It cleans up its own containers and
volumes.

## Record live data

The collector can read Binance's public market data instead of the replay. This
needs no account and no API key, but Binance must be reachable from where you
are. Start from the quick start above (the image must be built). These commands
delete the demo data first, so the database holds only live data:

```sh
docker compose down -v
COLLECTOR__BINANCE_BASE_URL=wss://stream.binance.com:443 docker compose up -d --no-build
```

```powershell
docker compose down -v
$env:COLLECTOR__BINANCE_BASE_URL = "wss://stream.binance.com:443"
docker compose up -d --no-build
```

Wait a minute, then look at the collector log. This and the next commands are the
same in PowerShell:

```sh
docker compose logs collector
```

Every 10 seconds it says how many messages it received. In one run (Windows 11,
Docker Desktop, BTCUSDT and ETHUSDT, 60 seconds after `up` returned) it showed
this, without the time stamps and the `collector-1 |` prefix:

```text
INFO crypto_collector::collector: Connecting to Binance WebSocket: wss://stream.binance.com:443/stream?streams=btcusdt@depth@100ms/btcusdt@trade/ethusdt@depth@100ms/ethusdt@trade
WARN librdkafka: librdkafka: GETPID [thrd:main]: Failed to acquire idempotence PID from broker kafka:29092/1: Broker: Coordinator load in progress: retrying
INFO connect_and_run: crypto_collector::collector: WebSocket connection established
INFO connect_and_run: crypto_collector::collector: Received 5137 messages, 0 not delivered to Kafka
INFO connect_and_run: crypto_collector::collector: Received 2026 messages, 0 not delivered to Kafka
...
```

The `WARN` line appears while Kafka is still starting; the collector retries by
itself. Count the rows:

```sh
docker compose exec -T postgres psql -U postgres -d crypto -c "SELECT symbol, count(*) AS trades FROM trades GROUP BY symbol ORDER BY symbol"
docker compose exec -T postgres psql -U postgres -d crypto -c "SELECT symbol, count(*) AS updates FROM order_books GROUP BY symbol ORDER BY symbol"
```

In the same run:

```text
 symbol  | trades
---------+--------
 BTCUSDT |   7828
 ETHUSDT |  15524
(2 rows)

 symbol  | updates
---------+---------
 BTCUSDT |     629
 ETHUSDT |     629
(2 rows)
```

Your numbers will differ: they depend on the market. Order-book updates come
about 10 times a second per symbol. The queries in
[`docs/queries.sql`](docs/queries.sql) work on live data too. In the same run,
the latest trade per symbol was:

```text
 symbol  |  trade_id  |     price      |  quantity  |         event_time
---------+------------+----------------+------------+----------------------------
 BTCUSDT | 6972830209 | 45159.82000000 | 0.15738000 | 2026-12-04 23:34:02.47+00
 ETHUSDT | 4568547224 |  1420.82000000 | 0.00500000 | 2026-12-04 23:34:02.486+00
(2 rows)
```

and the check for gaps in trade ids found none.

`docker compose stop collector` stops recording. Events after that are not
fetched later. In PowerShell, run `Remove-Item Env:COLLECTOR__BINANCE_BASE_URL`
before the next `docker compose up`, or it reads live data again. A CI job does
the same recording once a week, through Binance's market-data address
`wss://data-stream.binance.vision:443`. It is allowed to fail: Binance refuses
connections from some countries, including the United States, where most CI
machines are.

## Binance Spot and configuration

Compose defaults to the replay. To use live data every time, copy
[`.env.example`](.env.example) to `.env` and uncomment
`COLLECTOR__BINANCE_BASE_URL` before starting the stack. See also
[Record live data](#record-live-data).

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
(collector) and `http://localhost:9091/metrics` (processor).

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

In Windows PowerShell 5.1, the one built into Windows, `>` writes the file as
UTF-16, and `psql` cannot read it back. Write the file in the container and copy
it out instead:

```powershell
docker compose exec -T postgres pg_dump -U postgres -f /tmp/backup.sql crypto
docker compose cp postgres:/tmp/backup.sql backup.sql
```

`backup.sql` is plain SQL. To restore it, stop the processor and load the file
into an empty database:

```sh
docker compose stop processor
docker compose exec -T postgres dropdb -U postgres crypto
docker compose exec -T postgres createdb -U postgres crypto
docker compose exec -T postgres psql -U postgres -d crypto -v ON_ERROR_STOP=1 < backup.sql
```

In PowerShell, copy the file in and load it there instead of the last line:

```powershell
docker compose cp backup.sql postgres:/tmp/backup.sql
docker compose exec -T postgres psql -U postgres -d crypto -v ON_ERROR_STOP=1 -f /tmp/backup.sql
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
are not built, run `cargo tree -i rsa --target all`. CI runs `cargo audit`, which
ignores these two ([`.cargo/audit.toml`](.cargo/audit.toml)) and fails on any other
known vulnerability.

The container build runs the workspace tests. Native builds also need a C/C++
toolchain and CMake for `librdkafka`; on Windows, run Cargo from a Visual Studio
Developer Command Prompt with C++ build tools installed.

## Changes

See [CHANGELOG.md](CHANGELOG.md).

## License

Licensed under either of

- [Apache License, Version 2.0](LICENSE-APACHE)
- [MIT license](LICENSE-MIT)

at your option.

Unless you explicitly state otherwise, any contribution you submit for inclusion in
this project, as defined in the Apache-2.0 license, is licensed as above, without
any additional terms or conditions.
