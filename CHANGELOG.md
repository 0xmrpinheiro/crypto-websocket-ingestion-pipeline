# Changelog

All notable changes to this project are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). There are no releases yet.

## Unreleased

### Fixed

- The collector no longer crashes on its first `wss://` connection. It now sets up
  TLS itself, so live Binance data works. A test makes a real TLS handshake.
- The collector waits before each reconnect, replaces a connection that goes silent,
  and does not wait for Kafka after each message.
- A failed insert no longer drops the whole batch. The processor keeps the batch and
  tries again until PostgreSQL is back.
- A restart no longer reads the whole topic again. Kafka offsets are committed only
  after the database commit.

### Changed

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
- Docker Compose passes the documented settings on, the host ports can be changed,
  and both programs have a restart policy and a health check.
- PostgreSQL and Kafka get 60 seconds to start before a failed health check counts,
  so a slow first start no longer stops `docker compose up`.

### Removed

- Unused code: the rate limiter, the circuit breaker, the heartbeat type, the
  load-test script and the Grafana file.

### Added

- README: how to upgrade from an earlier version, with backup and restore commands.
- README: what can be lost, supported platforms, what this is and is not, and how
  to record live data.
- `docs/queries.sql`: example queries, tested against the replay.
- CI: `cargo audit`, a weekly run, a job that runs the README quick start, a weekly
  non-blocking check with live Binance data, and one `all checks passed` job.
- Dependabot: weekly grouped updates for Cargo and GitHub Actions.
- The smoke test covers a restart, bad messages, a lost database connection, a
  database outage and a clean stop.
