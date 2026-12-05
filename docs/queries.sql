-- Example queries for the pipeline's PostgreSQL database.
--
-- Run all of them, on macOS or Linux:
--   docker compose exec -T postgres psql -U postgres -d crypto < docs/queries.sql
-- in Windows PowerShell:
--   Get-Content docs\queries.sql | docker compose exec -T postgres psql -U postgres -d crypto
-- or paste one query into:
--   docker compose exec postgres psql -U postgres -d crypto
--
-- Times are in UTC, the time zone of the postgres container. "event_time" is the
-- exchange time of the event; "created_at" is when the row was stored.
-- The outputs below are from the bundled replay (one trade, one order-book update)
-- in a fresh database, as printed by psql -A. Without -A, psql pads the columns.


-- 1. The latest trade of each symbol.
SELECT DISTINCT ON (symbol)
    symbol, trade_id, price, quantity, event_time
FROM trades
ORDER BY symbol, trade_id DESC;
-- symbol|trade_id|price|quantity|event_time
-- BTCUSDT|424242|65000.00|0.001|2025-10-09 08:53:20+00
-- (1 row)


-- 2. Trades per minute and symbol, for the last hour of data.
--    "vwap" is the average price weighted by quantity.
SELECT
    symbol,
    date_trunc('minute', event_time) AS minute,
    count(*) AS trades,
    sum(quantity) AS volume,
    round(sum(quote_quantity) / nullif(sum(quantity), 0), 2) AS vwap
FROM trades
WHERE event_time > (SELECT max(event_time) FROM trades) - interval '1 hour'
GROUP BY symbol, minute
ORDER BY symbol, minute;
-- symbol|minute|trades|volume|vwap
-- BTCUSDT|2025-10-09 08:53:00+00|1|0.001|65000.00
-- (1 row)


-- 3. The best bid and ask in the latest order-book update of each stream.
--    These rows are updates (deltas), not the full book: each one lists only the
--    price levels that changed, and a quantity of 0 removes a level. So this is
--    the best price that changed, not always the best price in the book. A
--    negative spread shows that the update did not touch the top of the book.
WITH latest AS (
    SELECT DISTINCT ON (stream_id) *
    FROM order_books
    ORDER BY stream_id, final_update_id DESC
)
SELECT
    symbol,
    final_update_id,
    best_bid,
    best_ask,
    best_ask - best_bid AS spread
FROM latest,
LATERAL (
    SELECT max((level->>'price')::numeric) AS best_bid
    FROM jsonb_array_elements(bids) AS level
    WHERE level->>'price' ~ '^[0-9]+(\.[0-9]+)?$' AND level->>'quantity' ~ '[1-9]'
) AS b,
LATERAL (
    SELECT min((level->>'price')::numeric) AS best_ask
    FROM jsonb_array_elements(asks) AS level
    WHERE level->>'price' ~ '^[0-9]+(\.[0-9]+)?$' AND level->>'quantity' ~ '[1-9]'
) AS a
ORDER BY symbol;
-- symbol|final_update_id|best_bid|best_ask|spread
-- BTCUSDT|402|64999.00|65001.00|2.00
-- (1 row)


-- 4. Gaps in trade ids: trades the pipeline did not store. Binance numbers the
--    trades of each symbol 1, 2, 3, ... so a gap means missed events, for example
--    while the collector was stopped or reconnecting. Only gaps between the first
--    and the last stored trade are found.
SELECT symbol, missing_from, missing_to, missing_to - missing_from + 1 AS missing
FROM (
    SELECT
        symbol,
        lag(trade_id) OVER (PARTITION BY symbol ORDER BY trade_id) + 1 AS missing_from,
        trade_id - 1 AS missing_to
    FROM trades
) AS steps
WHERE missing_to >= missing_from
ORDER BY symbol, missing_from;
-- symbol|missing_from|missing_to|missing
-- (0 rows)


-- 5. Gaps in order-book update ids: updates the pipeline did not store. Each
--    update of a stream covers the ids first_update_id to final_update_id, so the
--    next one starts at final_update_id + 1. While it runs, the collector counts
--    the same gaps in /metrics (see the README).
SELECT stream_id, missing_from, missing_to, missing_to - missing_from + 1 AS missing
FROM (
    SELECT
        stream_id,
        lag(final_update_id) OVER (PARTITION BY stream_id ORDER BY final_update_id) + 1
            AS missing_from,
        first_update_id - 1 AS missing_to
    FROM order_books
) AS steps
WHERE missing_to >= missing_from
ORDER BY stream_id, missing_from;
-- stream_id|missing_from|missing_to|missing
-- (0 rows)


-- 6. Rows set aside by the upgrade from an earlier version (see the README).
--    Both counts are 0 in a database that was created by this version.
SELECT 'trades_set_aside' AS "table", count(*) AS rows FROM trades_set_aside
UNION ALL
SELECT 'order_books_set_aside', count(*) FROM order_books_set_aside;
-- table|rows
-- trades_set_aside|0
-- order_books_set_aside|0
-- (2 rows)
