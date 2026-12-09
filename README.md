# Crypto WebSocket Ingestion Pipeline

A Rust pipeline that takes Binance Spot trades and order-book deltas (and, if you
choose, aggregate trades and one-minute candles) from a WebSocket, publishes
normalized events to Kafka, and writes them to PostgreSQL.
The Docker Compose demo replays two bundled events, so you can verify the full
pipeline without an exchange connection or API key.

```text
Local WebSocket replay or Binance Spot -> Rust collector -> Kafka -> Rust processor -> PostgreSQL
```

## Supported

- **Docker Compose with Linux containers** on Linux, macOS or Windows. CI runs the
  stack on Ubuntu. It was also run by hand on Windows 11 with Docker Desktop
  (Docker Engine 29, Compose v5). macOS is not tested. CI cannot run the stack on
  macOS or Windows: GitHub's macOS runners have no Docker, and its Windows runners
  run only Windows containers.
- **Building outside Docker:** Rust 1.96, the version that CI and
  [`docker/Dockerfile`](docker/Dockerfile) use. CI builds and tests the programs on
  Ubuntu, macOS (Apple silicon) and Windows, with PostgreSQL. See
  [Development](#development).

## What this is and is not

- It is a reference template: a small, tested example of a WebSocket to Kafka
  to PostgreSQL pipeline that you can read, run and change.
- Getting events from Binance into Kafka is best effort. Events can be lost on
  the way, for example while the collector is stopped or reconnecting. See
  [What can be lost](#what-can-be-lost).
- The collector counts the holes it sees in trade ids, aggregate trade ids and
  order-book update ids, logs them and shows them in [`/metrics`](#metrics). It can
  fetch the missing trades over Binance's REST API, if you turn that on: see
  [Trade backfill](#trade-backfill). It never fills holes in aggregate trades or
  order-book updates.
- From Kafka into PostgreSQL it is at least once, and each event is stored once.
- It does not fetch an order-book snapshot over REST and does not rebuild the
  order book. Order-book rows are deltas. After a gap, nothing catches up.
- It reads one exchange (Binance Spot): trades, aggregate trades, one-minute
  candles and order-book deltas, for the symbols you choose. See [Streams](#streams).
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
trade per symbol, trades per minute, the order-book spread, gaps in trade ids
and in order-book update ids, and rows set aside by an upgrade. Each one shows its output for the replay. To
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
messages, breaks the database connection, sends 5,000 made-up events and stops the
programs, and checks that none of these events is lost or stored twice. It cleans up its own containers and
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

- [`config/collector.toml`](config/collector.toml): symbols, streams, Kafka topics
  and brokers, WebSocket URL, reconnect backoff, metrics port, and the
  [trade backfill](#trade-backfill) with its REST URL.
- [`config/processor.toml`](config/processor.toml): Kafka brokers and topics,
  PostgreSQL URL, batch size, and metrics port.
- Environment variables override the files: `COLLECTOR__` or `PROCESSOR__` plus the
  setting name. Use comma-separated values for the broker, symbol and stream lists.
- Compose passes these variables on from your shell or `.env`, except
  `METRICS_PORT` and `TLS_CA_FILE`. Change the port on your machine with
  `POSTGRES_HOST_PORT`, `KAFKA_HOST_PORT`, `COLLECTOR_HOST_PORT` or
  `PROCESSOR_HOST_PORT`.
- `COLLECTOR__TLS_CA_FILE` names a PEM file with extra certificates to trust, for the
  WebSocket and the REST API.

### Streams

`symbols` and `streams` decide what the collector reads. It reads every stream
kind for every symbol, on one connection. The kinds are:

| Kind          | Binance stream             | Goes to                                    |
|---------------|----------------------------|--------------------------------------------|
| `trade`       | `<symbol>@trade`           | `crypto.trades`, table `trades`            |
| `aggTrade`    | `<symbol>@aggTrade`        | `crypto.agg_trades`, table `agg_trades`    |
| `depth`       | `<symbol>@depth`, each 1 s | `crypto.order_books`, table `order_books`  |
| `depth@100ms` | `<symbol>@depth@100ms`     | `crypto.order_books`, table `order_books`  |
| `kline_1m`    | `<symbol>@kline_1m`        | `crypto.klines`, table `klines`            |

The default is `depth@100ms` and `trade`. For example, trades only, for three
symbols:

```sh
COLLECTOR__SYMBOLS=btcusdt,ethusdt,solusdt COLLECTOR__STREAMS=trade docker compose up -d --no-build
```

- An aggregate trade (`aggTrade`) combines the trades of one taker order at one
  price; its row names the first and last trade id. Binance numbers the aggregate
  trades of each symbol 1, 2, 3, ... like trades, and the collector checks them for
  gaps in the same way.
- A candle (`kline_1m`) sums up one minute: open, high, low and close price, volumes
  and number of trades. Binance sends the open candle again when it changes, up to
  every 2 seconds, and once more when it closes. Kafka gets each of these; the table
  `klines` gets only the closed candle, one row per symbol and minute. Its
  `event_time` is the start of the minute. A minute without trades has trade ids
  of -1. Candles are not checked for gaps.
- The replay sends the events in [`fixtures/`](fixtures/) of the streams it is asked
  for: with the default kinds one trade and one order-book update of BTCUSDT, with
  `aggTrade` and `kline_1m` also an aggregate trade and a closed candle.

Names are trimmed, and a repeated name is read once. Symbols are lowercased; kinds
may be written in any case and are sent to Binance as in the table (it ignores
`aggtrade`). The collector does not start, and says why, when a list is empty, a kind
is not one of the five above, or symbols times kinds is more than 1024 (the most that
Binance takes on one connection). Other kinds, such as `bookTicker`, have other fields
and would need new types in [`crates/shared/src/types.rs`](crates/shared/src/types.rs).

### Trade backfill

With `backfill_trades = true` (or `COLLECTOR__BACKFILL_TRADES=true`), the collector
fetches the trades of each hole that it finds in the trade ids of a symbol, on an open
connection or across a reconnect. It asks Binance's REST API at `binance_rest_url`
(default `https://api.binance.com`) with `GET /api/v3/historicalTrades`, which needs
no API key, and sends the trades to `crypto.trades` like the ones from the WebSocket.
It is off by default. Turn it on with live data only: the replay's trades are made up.

- One request fetches up to 1,000 trades and costs 25 of the request weight that
  Binance allows one IP address in a minute, 6,000 when this was written. The
  collector uses a fifth of that, one request every 1.25 seconds, so that other
  programs on the same address keep room. After a 429 or 418 answer it waits as long
  as Binance asks in `Retry-After`, or a minute.
- Holes are filled one after the other, in the order they were found. A hole of more
  than 100,000 trades (100 requests, about two minutes) is not fetched, and neither
  is a hole found while 1,000 others wait.
- A request that fails, or that brings no new trades, is tried again after 1, 2 and
  4 seconds. Then the rest of the hole is given up. Failed requests count in
  `errors_total`.
- Each hole is logged when it is filled, for example
  `Filled the gap in trades of BTCUSDT: 2 trades fetched, 3 to 4`, or when it is not
  filled completely, for example
  `Gap in trades of BTCUSDT not filled, 7 to 200006: more than 100000 trades`. Those
  count in `trade_gaps_not_filled_total`.
- A trade can reach Kafka twice, from the WebSocket and from the backfill. The
  database keeps one row per symbol and trade id, so it is stored once.
- REST gives no event time (`E`), so `store_lag_seconds` counts a fetched trade from
  its trade time: it shows how late the trade was stored.
- Holes while the collector was stopped are not found (see the gap counters under
  [Metrics](#metrics)), so they are not fetched.
- `binance_rest_url` must be reachable. Binance refuses some countries, as for the
  WebSocket. Its market-data address, `https://data-api.binance.vision`, does not
  serve this request.

### Metrics

Prometheus-format metrics are served on `http://localhost:9090/metrics`
(collector) and `http://localhost:9091/metrics` (processor). They start from 0 when
a program starts.

| Metric | Program | Labels | What it counts |
|--------|---------|--------|----------------|
| `messages_processed_total` | collector | | Events read from the WebSocket and handed to Kafka. An event that Kafka has already confirmed is not counted again. |
| `messages_processed_total` | processor | | Messages read from Kafka that could be decoded. |
| `errors_total` | both | | Errors of any kind, for example an event that Kafka did not take, a message sent to `crypto.dlq`, a failed batch. |
| `reconnect_count` | both | | Times the collector lost its WebSocket connection and tried again. Always 0 in the processor. |
| `trade_id_gaps_total` | collector | `symbol`, `across_reconnect` | Holes in the trade ids of a symbol. |
| `trade_ids_missed_total` | collector | `symbol`, `across_reconnect` | Trade ids in those holes. |
| `agg_trade_id_gaps_total` | collector | `symbol`, `across_reconnect` | Holes in the aggregate trade ids of a symbol. |
| `agg_trade_ids_missed_total` | collector | `symbol`, `across_reconnect` | Aggregate trade ids in those holes. |
| `depth_update_gaps_total` | collector | `stream`, `across_reconnect` | Holes in the update ids of an order-book stream: an update whose first id `U` is more than the last id `u` of the update before it plus 1. |
| `depth_update_ids_missed_total` | collector | `stream`, `across_reconnect` | Update ids in those holes. |
| `trades_backfilled_total` | collector | `symbol` | Trades fetched over REST by the [trade backfill](#trade-backfill) and handed to Kafka. Not counted in `messages_processed_total`. |
| `trade_gaps_not_filled_total` | collector | `symbol` | Holes in the trade ids that the trade backfill did not fill completely: too large, too many waiting, or Binance did not send every trade. Always 0 while the backfill is off. |
| `id_resets_total` | collector | `kind` (`trade`, `aggTrade`, `depth`) | Ids that jumped by more than one billion, forward or back. Not counted as gaps. |
| `events_not_checked_total` | collector | `kind`, `reason` | Events that were not checked for gaps. `reason` is `unexpected_stream` (a symbol or stream that the collector did not ask for) or `first_id_after_last` (an order-book update whose `U` is larger than its `u`). |
| `receive_lag_seconds` | collector | `kind` (`trade`, `aggTrade`, `depth`, `kline`) | Histogram: from the exchange's event time (`E`) to the moment the collector read the event. |
| `store_lag_seconds` | processor | `kind` | Histogram: from the exchange's event time to the database commit that stored the event. Events that were already stored are not counted, nor candles that are not closed yet. |

About the gap counters:

- Each gap is also logged once, for example
  `Gap in trades of BTCUSDT after a reconnect: 3 trade ids missing, 7 to 9`.
- `across_reconnect="true"` means the hole lies between two connections: the
  events were sent while the collector was reconnecting. `"false"` means they went
  missing on an open connection.
- The collector remembers the last id per symbol and stream only while it runs.
  The first event after a start is never a gap, so holes while the collector was
  stopped are not counted. To find those, run the gap queries 4 and 5 in
  [`docs/queries.sql`](docs/queries.sql) on the stored rows.
- An event with an id that was already seen, or an older one, is not a gap.
- Only the symbols and streams in the settings are checked. The names in the events
  come from the server; an event for any other name is not checked, so it adds no
  labels and takes no memory. It counts in `events_not_checked_total` and is logged,
  and it is still sent to Kafka. So is an order-book update whose first id `U` is
  larger than its last id `u`.
- An id that jumps by more than one billion (1,000,000,000), forward or back, is not a
  gap. Such a jump is most likely a wrong id, or the numbering started again. The
  collector logs it, counts it in `id_resets_total`, adds nothing to the missed
  counters, and checks the next ids against the new one. A wrong id followed by the
  right ones counts two resets. For scale: the busiest rate in the recording in
  [Disk use](#disk-use-and-kafka-retention) was about 11,700 trades a minute for one
  symbol, about 17 million trade ids a day.
- Nothing fetches missing order-book updates, aggregate trades or candles. Missing
  trades are fetched only by the [trade backfill](#trade-backfill), which is off by
  default.

The lag histograms compare the exchange's clock with this machine's clock, so a
clock that is off makes them wrong by the same amount. A lag below 0 counts as 0.
The buckets go from 5 ms to 1 hour. In Prometheus, for example:
`histogram_quantile(0.99, rate(receive_lag_seconds_bucket[5m]))`.

The processor's `/health` answers with status 503 when a message that it has read has
waited more than 60 seconds to be stored. It does not notice that Kafka is down, and it
does not answer while the database is being upgraded.

The programs refuse settings that cannot work: for example a delay of 0, a WebSocket
URL that is not `ws://` or `wss://`, a symbol that is not a plain name, or an empty
topic. With the trade backfill on, the REST URL must be `http://` or `https://`.

Restart the processor after you delete and recreate a Kafka topic. It does not notice
that the topic is a new one.

## What can be lost

- **Between Binance and Kafka, events can be lost.**
  - Events sent while the collector is stopped are not fetched later. Of the events
    sent while it is disconnected, only trades are fetched, and only with the
    [trade backfill](#trade-backfill) on. It gives up on holes that are too large or
    that Binance does not serve; each of those counts in
    `trade_gaps_not_filled_total`.
  - An event that Kafka does not accept within 30 seconds is dropped. Up to 100,000
    events wait in memory. When that queue is full, each new event waits up to
    5 seconds for room and is then dropped.
  - Every dropped event counts in `errors_total`, and the log says how many there were.
- **Between Kafka and PostgreSQL, no event is lost while Kafka still holds it.** Each
  event is stored once, or goes to the topic `crypto.dlq` if it cannot be stored. Only
  then is it marked as read. After a crash the processor may read some events again,
  and the database skips the ones it already has. Two trades are the same when symbol
  and trade id match; two aggregate trades when symbol and aggregate trade id match; two
  order-book updates when stream and final update id match; two candles when symbol,
  interval and open time match. The first one is kept.
- **While PostgreSQL or `crypto.dlq` is not available**, the processor keeps trying. It
  stops reading from Kafka after about ten batches and goes on when it can.

Messages go to `crypto.dlq` when they cannot be stored: for example bad JSON, a price
that is not a number, or a name of more than 200 bytes.

- The `error` header says why. The `source` header says where the message came from:
  topic/partition/offset.
- A message that is too large for the topic is cut to its first 1000 bytes. The whole
  message stays at its `source` for as long as Kafka keeps it (see
  [Disk use and Kafka retention](#disk-use-and-kafka-retention)). The topic must accept
  messages of 4 KB, or the processor waits until it does.
- The same message can appear more than once, with the same `source`.

## Disk use and Kafka retention

Live data fills the disk in two places: Kafka keeps every event for a while, and
PostgreSQL keeps every row until you delete it.

**Kafka** deletes old events of a topic once they are older than 72 hours, or once
the topic is larger than 2 GiB. Compose sets this on the broker
([`docker-compose.yml`](docker-compose.yml)); change it with `KAFKA_RETENTION_HOURS`
and `KAFKA_RETENTION_BYTES` in your shell or `.env`. The size is in bytes, per
partition; each topic here has one partition.

Kafka deletes whole segment files, never single events:

- A file is closed when it reaches 100 MiB, or when it is 24 hours old and a new
  event arrives (Compose sets `KAFKA_LOG_ROLL_HOURS` to 24; Kafka's default is 7
  days). Kafka never deletes the open file.
- A closed file is deleted when its newest event is older than 72 hours, or when the
  partition is over the size limit.

So, unless the size limit comes first, Kafka keeps each event for at least 72 hours,
and for about 96 hours at most on a topic that gets events all the time. A topic that
gets no new events at all keeps its last file. A partition can hold up to 100 MiB
more than the size limit. With five topics, Kafka needs at most about 11 GB. A topic
that gets no events takes almost no space, such as `crypto.klines` while the
collector does not read `kline_1m`.

The processor must store events before Kafka deletes them: if PostgreSQL is down for
longer than Kafka keeps the events, they are lost. The broker reads these settings
when it starts, so run `docker compose up -d` again after you change them.

**PostgreSQL** has no limit. To delete rows older than 7 days, for example:

```sh
docker compose exec -T postgres psql -U postgres -d crypto -c "DELETE FROM trades WHERE event_time < now() - interval '7 days'"
docker compose exec -T postgres psql -U postgres -d crypto -c "DELETE FROM order_books WHERE event_time < now() - interval '7 days'"
```

The same works for `agg_trades` and `klines`.

PostgreSQL reuses the freed space for new rows; the files on disk mostly stay as
large as they were. It also keeps up to about 1 GB of write-ahead log
(`max_wal_size`), which the numbers below leave out.

**How much, measured.** One live recording of 9 minutes (the commands of
[Record live data](#record-live-data), on Saturday 5 December 2026 from 15:45 UTC,
BTCUSDT and ETHUSDT, default streams). Between the first and the ninth minute
(482 seconds), the sizes grew by:

| Where | Per second | Per day, extrapolated |
|-------|-----------:|----------------------:|
| Kafka, `crypto.trades` | 9.8 KB | 0.85 GB |
| Kafka, `crypto.order_books` | 29.1 KB | 2.5 GB |
| PostgreSQL, `trades` with indexes | 56.6 KB | 4.9 GB |
| PostgreSQL, `order_books` with indexes | 35.6 KB | 3.1 GB |
| **All** | **131 KB** | **11.3 GB** |

In that time 221 trades and 20 order-book updates arrived per second. A stored trade
took about 256 bytes and an order-book update about 1,780 bytes. In Kafka, the
collector compressed messages with snappy, so a trade took 44 bytes there.

The collector now compresses with LZ4, because librdkafka on Windows has no snappy.
On one minute of the same streams (9 December 2026), compressed in batches of up to
5 ms and 10 KB as the producer makes them, LZ4 made the trades about a fifth smaller
than snappy and the order-book updates about 5% larger. So Kafka needs about as much
in total as above.

These numbers are an extrapolation from 8 minutes. Trades depend on the market: in
this recording, the trades per minute of one symbol went from about 3,500 to 11,700.
Order-book updates come 10 times a second per symbol whatever the market does, but
their size varies. So, as a rough guide only: about 4 GB a day per symbol in
PostgreSQL. At these rates, `crypto.order_books` would reach the 2 GiB limit after
about 20 hours and `crypto.trades` after about 2.5 days, so Kafka would hold less
than 72 hours of events.

In the same recording, the collector counted no gaps, and `docs/queries.sql` found
none in the stored rows. The lag histograms put 95% of the trades and 98% of the
order-book updates between 1 and 2.5 seconds, both on arrival and when stored, and
all of them under 5 seconds. The means were 1.7 to 1.9 seconds. No event had a lag
under 1 second. This machine's clock was not synchronized with a time server at the
time, so these lags include an unknown difference between its clock and Binance's.

## Volume test with made-up events

The replay server can send made-up events instead of the two fixtures. They look
like Binance trades and order-book updates (three in four are trades), but prices
and quantities are random. Trade ids and update ids have no gaps. The same seed
gives the same events; only the event times are the time of sending. Each new
connection gets the same events again from the start.

| Variable         | Default                 | Meaning |
|------------------|-------------------------|---------|
| `REPLAY_EVENTS`  | `0`                     | How many made-up events to send. `0` sends the two fixtures. |
| `REPLAY_RATE`    | `0`                     | Events per second. `0` sends as fast as it can. |
| `REPLAY_SEED`    | `1`                     | Seed of the random numbers. |
| `REPLAY_SYMBOLS` | `synthausdt,synthbusdt` | Comma-separated symbols. |

The smoke test has a stage for this. It starts its own Compose project, sends the
events, waits until every one is stored, checks that no gap was counted, and prints
the rows per second and the mean lag:

```sh
SMOKE_STAGES=synthetic SYNTHETIC_EVENTS=200000 SYNTHETIC_RATE=0 bash scripts/smoke_test.sh
```

One run of that command, on one machine (AMD Ryzen 7 3800X with 8 cores, 32 GB,
Windows 11, Docker Desktop with 16 CPUs and 15.6 GB for Docker), all default
settings:

```text
== 200000 made-up events (rate 0/s, 0 = no limit) are all stored, without gaps
  replayed fixture rows stored first: 5s
  all events stored: 91s
  200000 rows, 89.6 s from the first to the last batch: 2232 rows per second
  mean receive lag: 0.081 s, mean store lag: 44.766 s
Replay: sent 200000 events in 5.1 s, 39422 per second
```

So the whole pipeline stored about 2,200 events per second. The processor is the
slow part: it stores batches of 100 rows (`PROCESSOR__BATCH_SIZE`), one insert per
row, and the events waited in Kafka (hence the mean store lag of 45 s). This is one
run; other machines and other runs give other numbers. To use the made-up events in
the demo stack instead:

```sh
REPLAY_EVENTS=100000 REPLAY_RATE=1000 docker compose up -d --no-build
```

## Use this as a template

The parts that make the pipeline at least once from Kafka to PostgreSQL work for
any feed. Keep them when you change the rest:

- The processor commits Kafka offsets only after the database transaction is
  committed ([`crates/processor/src/processor.rs`](crates/processor/src/processor.rs)).
- Each table has a unique index on a key that the source gives each event, and every
  insert uses `ON CONFLICT DO NOTHING`
  ([`crates/processor/src/store.rs`](crates/processor/src/store.rs)). Reading a
  message twice then stores it once.
- Rows that the database refuses go to the DLQ topic; every other error keeps the
  batch and tries again.

To make it your own:

1. Copy the repository (with GitHub's "Use this template" button if the owner
   has turned it on, or clone it and push it to a new repository).
2. Names: the crate names in `crates/*/Cargo.toml`, the topics in
   [`config/`](config/) and [`scripts/create_topics.sh`](scripts/create_topics.sh),
   the consumer group `crypto-processor` in `processor.rs`, and the image name
   (`PIPELINE_IMAGE`) in [`docker-compose.yml`](docker-compose.yml).
3. Another feed: the message types in
   [`crates/shared/src/types.rs`](crates/shared/src/types.rs), the stream names in
   `stream_names` in [`crates/collector/src/collector.rs`](crates/collector/src/collector.rs),
   and the gap rules in [`crates/collector/src/continuity.rs`](crates/collector/src/continuity.rs).
   Change [`fixtures/`](fixtures/) and the made-up events in
   [`crates/collector/src/synthetic.rs`](crates/collector/src/synthetic.rs) to the new
   shape, so that the replay and the volume test still work.
4. Other tables or columns: add a new file to [`migrations/`](migrations/). Never
   change a file that a database has already run: the processor checks them and
   refuses to start. Then change the insert in `store.rs` and the checks in
   [`crates/processor/src/batch.rs`](crates/processor/src/batch.rs).
5. Check your change with `cargo test`, the smoke test and the volume test. The
   smoke test checks the rows of the bundled fixtures and the made-up symbols by
   name: change those checks in [`scripts/smoke_test.sh`](scripts/smoke_test.sh)
   along with the data.

The release workflow publishes the image of your copy under your own account: see
[Prebuilt image](#prebuilt-image).

## Prebuilt image

[`.github/workflows/release.yml`](.github/workflows/release.yml) builds the image for
`linux/amd64` and `linux/arm64` and publishes it to the GitHub Container Registry as
`ghcr.io/<owner>/<repository>`, in lower case, when a version tag such as `v0.1.0`
or `v0.1.0-rc.1` is pushed. Other tags do not start it, and nothing else does. The image holds the collector, the processor and the replay server, and
its build runs the tests.

The first release is 0.1.0. Compose can use its image instead of building:

```sh
PIPELINE_IMAGE=ghcr.io/0xmrpinheiro/crypto-websocket-ingestion-pipeline:0.1.0 docker compose up -d --no-build
```

After the first release, check the package's visibility in its settings on GitHub:
others can pull it only when it is public.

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
- drops the table `dead_letter_queue`, which no version has used;
- adds the empty tables `agg_trades` and `klines`. From 0.1.0, this is the only change.

The processor also reads the Kafka topics `crypto.agg_trades` and `crypto.klines`.
Compose creates them; with your own Kafka, create them before the processor starts.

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

`Cargo.lock` lists one crate with a known security advisory that is never built:
`libsqlite3-sys` (RUSTSEC-2026-0459). It belongs to the SQLite part of sqlx, which this
project does not use. To check that it is not built, run
`cargo tree -i libsqlite3-sys --target all`. CI runs `cargo audit`, which ignores this
one ([`.cargo/audit.toml`](.cargo/audit.toml)) and fails on any other known
vulnerability.

The container build runs the workspace tests. Native builds also need a C/C++
toolchain and CMake on `PATH` for `librdkafka`:

- macOS: Xcode's command line tools and CMake, for example from Homebrew.
- Windows: Visual Studio or its Build Tools with C++, and CMake. A Visual Studio
  Developer Command Prompt puts the CMake that comes with Visual Studio on `PATH`;
  with CMake on `PATH` already, any shell works. CI builds from Git Bash.

On Windows the programs stop on Ctrl-C only: Windows has no SIGTERM, so the two
tests that stop the collector with it run on Linux and macOS only.

## Roadmap

Planned work is tracked as issues in the
[v0.2.0 milestone](https://github.com/0xmrpinheiro/crypto-websocket-ingestion-pipeline/milestone/1):
an optional order-book snapshot and rebuild, backfilling trade-id gaps over REST,
`aggTrade` and `kline_1m` streams, and testing on macOS and Windows. Until they ship,
[What this is and is not](#what-this-is-and-is-not) describes what the pipeline does today.
To suggest something else,
[open an issue](https://github.com/0xmrpinheiro/crypto-websocket-ingestion-pipeline/issues/new).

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
