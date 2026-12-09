# Changelog

All notable changes to this project are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## Unreleased

### Added

- The collector can fetch the trades missing from a hole in the trade ids over
  Binance's REST API (`backfill_trades`, off by default), within a fifth of Binance's
  request weight limit. New metrics: `trades_backfilled_total` and
  `trade_gaps_not_filled_total`. See "Trade backfill" in the README.
- The stream kinds `aggTrade` (aggregate trades) and `kline_1m` (one-minute candles),
  off by default. They go to the new Kafka topics `crypto.agg_trades` and
  `crypto.klines` and to the new tables `agg_trades` and `klines`, which keep closed
  candles only. Aggregate trade ids are checked for gaps like trade ids. The processor
  reads the new topics too: Compose creates them; with your own Kafka, create them.

### Changed

- The replay sends only the fixtures of the streams that it is asked for, as Binance
  does. Stream kinds in the settings may be written in any case.
- serde, serde_core and serde_derive are now 1.0.230, and pin-project-lite is now
  0.2.19. The versions in `Cargo.lock` had been yanked.
- The collector compresses Kafka messages with LZ4 instead of snappy. librdkafka
  built on Windows has no snappy, so the collector could not start there. Every
  librdkafka build has LZ4.
- CI also builds and tests the programs on macOS and Windows, outside Docker. The
  README's "Supported" and "Development" say what works there.

### Security

- serde_json is now 1.0.157, which fixes RUSTSEC-2026-0649 and RUSTSEC-2026-0650.
  `cargo audit` reported both for 1.0.154.

## 0.1.0 - 2026-12-05

The first release. Its image is
`ghcr.io/0xmrpinheiro/crypto-websocket-ingestion-pipeline:0.1.0`.

### Fixed

- The collector no longer crashes on its first `wss://` connection. It now sets up
  TLS itself, so live Binance data works. A test makes a real TLS handshake.
- The collector waits before each reconnect, replaces a connection that goes silent,
  and does not wait for Kafka after each message.
- The gap checks follow only the symbols and streams in the settings. Before, every
  name sent by the server got its own entry in memory and its own metric labels.
  Other events are now counted in `events_not_checked_total` (reason
  `unexpected_stream`) and logged, and still sent to Kafka.
- One wrong, very large id no longer adds about 1.8e19 to the missed-id counters and
  no longer stops the gap checks of that symbol or stream. A jump of more than one
  billion ids, forward or back, is logged and counted in `id_resets_total`, and the
  checks go on from the new id.
- An order-book update whose first id `U` is larger than its last id `u` is no longer
  counted as a gap. It is counted in `events_not_checked_total` (reason
  `first_id_after_last`) and logged.
- The release workflow uses the image name in lower case, which the registry needs
  when the owner name has capitals.
- A failed insert no longer drops the whole batch. The processor keeps the batch and
  tries again until PostgreSQL is back.
- A restart no longer reads the whole topic again. Kafka offsets are committed only
  after the database commit.

### Changed

- Trade messages in Kafka carry the exchange's event time in a new field
  `event_time`. Messages without it are still read.
- The project is licensed under MIT or Apache-2.0, at your option. Before, it was
  MIT only.
- Each event is stored once. Two trades are the same when symbol and trade id match;
  two order-book updates when stream and final update id match. Unique indexes make
  the database refuse copies.
- The processor updates the database schema when it starts. The upgrade deletes
  duplicates, stores prices and quantities as numbers, adds an `event_time` column,
  moves rows that do not fit to `trades_set_aside` and `order_books_set_aside`, and
  drops the unused `dead_letter_queue` table. It is all or nothing.
- Messages that cannot be stored (bad JSON, a price that is not a number, a name that
  is too long) go to the Kafka topic `crypto.dlq`, with `error` and `source` headers.
  The processor waits until Kafka has them before it marks them as read.
- On SIGTERM, the processor stores its batch and leaves the consumer group, and the
  collector sends its queue. Both exit with code 0.
- The programs refuse settings that cannot work, for example a delay of 0.
- The processor's `/health` answers 503 when a message it has read has waited more
  than 60 seconds to be stored.
- `/metrics` sends a Content-Type, which Prometheus 3 needs.
- sqlx is now 0.8, which removes known vulnerabilities from the build.
- Dependencies upgraded: rdkafka 0.40 (bundled librdkafka 2.16.0), sqlx 0.9,
  axum 0.8, tokio-tungstenite 0.30, prometheus 0.14 and config 0.15. sqlx 0.9 no
  longer brings `rsa` into `Cargo.lock`, so `cargo audit` no longer ignores
  RUSTSEC-2023-0071.
- The collector's `wss://` connections use the aws-lc-rs crypto provider of rustls
  instead of *ring*, which rustls 0.23.48 deprecates because it has no post-quantum
  algorithms. The TLS handshake now offers the post-quantum key exchange
  X25519MLKEM768 first, with X25519 and the NIST curves still available.
- Docker Compose passes the documented settings on, the host ports can be changed,
  and both programs have a restart policy and a health check.
- PostgreSQL and Kafka get 60 seconds to start before a failed health check counts,
  so a slow first start no longer stops `docker compose up`.

### Removed

- Unused code: the rate limiter, the circuit breaker, the heartbeat type, the
  load-test script and the Grafana file.

### Added

- The collector counts holes in trade ids (per symbol) and in order-book update ids
  (per stream), also across reconnects, and logs each one. They are shown in
  `/metrics` as `trade_id_gaps_total`, `trade_ids_missed_total`,
  `depth_update_gaps_total` and `depth_update_ids_missed_total`. Nothing fills them.
- Lag histograms: `receive_lag_seconds` (collector, exchange event time to receipt)
  and `store_lag_seconds` (processor, exchange event time to database commit).
- The setting `streams` (`COLLECTOR__STREAMS`) chooses the stream kinds read for
  each symbol: `trade`, `depth`, `depth@100ms`. Wrong values stop the collector with
  a clear message.
- The replay server can send made-up events: `REPLAY_EVENTS`, `REPLAY_RATE`,
  `REPLAY_SEED`, `REPLAY_SYMBOLS`. The same seed gives the same events. The smoke
  test has a stage for them, and the README has one measured throughput figure.
- Kafka retention is set in Compose (72 hours or 2 GiB per partition, one partition
  per topic, whichever comes first) and can be changed with `KAFKA_RETENTION_HOURS`
  and `KAFKA_RETENTION_BYTES`. Compose also closes segment files after 24 hours
  (`KAFKA_LOG_ROLL_HOURS`), so topics with few events are deleted on time too.
  The README gives the disk use measured in one live recording.
- A release workflow publishes the image to the GitHub Container Registry for
  amd64 and arm64 when a version tag such as `v0.1.0` is pushed. The Dockerfile no
  longer names a repository: the build argument `SOURCE_URL` sets the source label.
- `docs/queries.sql`: a query for gaps in order-book update ids.
- README: use this as a template, the list of metrics, disk use, the volume test.
- README: how to upgrade from an earlier version, with backup and restore commands.
- README: what can be lost, supported platforms, what this is and is not, and how
  to record live data.
- `docs/queries.sql`: example queries, tested against the replay.
- CI: `cargo audit`, a weekly run, a job that runs the README quick start, a weekly
  non-blocking check with live Binance data, and one `all checks passed` job.
- Dependabot: weekly grouped updates for Cargo and GitHub Actions.
- The smoke test covers a restart, bad messages, a lost database connection, a
  database outage and a clean stop.
