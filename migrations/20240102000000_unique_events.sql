-- Each event is stored once. Remove rows that earlier versions stored again
-- after a restart (the oldest copy stays), then make the database refuse copies.
DELETE FROM trades
USING (
    SELECT id, row_number() OVER (
        PARTITION BY symbol, trade_id ORDER BY created_at, id
    ) AS copy
    FROM trades
) AS numbered
WHERE trades.id = numbered.id AND numbered.copy > 1;

CREATE UNIQUE INDEX uq_trades_symbol_trade_id ON trades (symbol, trade_id);

DELETE FROM order_books
USING (
    SELECT id, row_number() OVER (
        PARTITION BY stream_id, final_update_id ORDER BY created_at, id
    ) AS copy
    FROM order_books
) AS numbered
WHERE order_books.id = numbered.id AND numbered.copy > 1;

CREATE UNIQUE INDEX uq_order_books_stream_id_final_update_id
    ON order_books (stream_id, final_update_id);

-- Never written. Failed messages go to the Kafka topic crypto.dlq.
DROP TABLE IF EXISTS dead_letter_queue;
