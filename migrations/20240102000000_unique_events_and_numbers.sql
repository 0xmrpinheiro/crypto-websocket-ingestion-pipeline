-- One migration, so one transaction: if any part fails, nothing changes.
LOCK TABLE trades, order_books IN ACCESS EXCLUSIVE MODE;

-- Rows that the rest of this migration cannot convert, or that the processor
-- would refuse today, move to their own tables unchanged.
CREATE TABLE trades_set_aside (LIKE trades);
CREATE TABLE order_books_set_aside (LIKE order_books);

WITH moved AS (
    DELETE FROM trades
    WHERE price !~ '^[0-9]+(\.[0-9]+)?$' OR length(price) > 1000
        OR quantity !~ '^[0-9]+(\.[0-9]+)?$' OR length(quantity) > 1000
        OR quote_quantity !~ '^[0-9]+(\.[0-9]+)?$' OR length(quote_quantity) > 2000
        OR "timestamp" NOT BETWEEN -210866803200000 AND 9224318015999000
        OR octet_length(symbol) > 200 OR octet_length(stream_id) > 200
    RETURNING *
)
INSERT INTO trades_set_aside SELECT * FROM moved;

WITH moved AS (
    DELETE FROM order_books
    WHERE "timestamp" NOT BETWEEN -210866803200000 AND 9224318015999000
        OR octet_length(symbol) > 200 OR octet_length(stream_id) > 200
    RETURNING *
)
INSERT INTO order_books_set_aside SELECT * FROM moved;

-- Each event is stored once. Remove rows that earlier versions stored again
-- after a restart (the oldest copy stays).
DELETE FROM trades
USING (
    SELECT id, row_number() OVER (
        PARTITION BY symbol, trade_id ORDER BY created_at, id
    ) AS copy
    FROM trades
) AS numbered
WHERE trades.id = numbered.id AND numbered.copy > 1;

DELETE FROM order_books
USING (
    SELECT id, row_number() OVER (
        PARTITION BY stream_id, final_update_id ORDER BY created_at, id
    ) AS copy
    FROM order_books
) AS numbered
WHERE order_books.id = numbered.id AND numbered.copy > 1;

-- Never written. Failed messages go to the Kafka topic crypto.dlq.
DROP TABLE IF EXISTS dead_letter_queue;

-- Store prices and quantities as numbers instead of text.
ALTER TABLE trades
    ALTER COLUMN price TYPE NUMERIC USING price::numeric,
    ALTER COLUMN quantity TYPE NUMERIC USING quantity::numeric,
    ALTER COLUMN quote_quantity TYPE NUMERIC USING quote_quantity::numeric;

-- "timestamp" is the exchange time in milliseconds. Add it as a real time value.
ALTER TABLE trades ADD COLUMN event_time TIMESTAMPTZ NOT NULL
    GENERATED ALWAYS AS (to_timestamp("timestamp" / 1000.0)) STORED;
ALTER TABLE order_books ADD COLUMN event_time TIMESTAMPTZ NOT NULL
    GENERATED ALWAYS AS (to_timestamp("timestamp" / 1000.0)) STORED;

-- Make the database refuse copies. This comes last: an index made earlier would
-- read the deleted rows too, and fail on a text too long for it. The changes above
-- rewrite both tables without them.
CREATE UNIQUE INDEX uq_trades_symbol_trade_id ON trades (symbol, trade_id);
CREATE UNIQUE INDEX uq_order_books_stream_id_final_update_id
    ON order_books (stream_id, final_update_id);
