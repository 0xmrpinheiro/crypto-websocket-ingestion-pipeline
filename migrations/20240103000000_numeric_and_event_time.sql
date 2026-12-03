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
