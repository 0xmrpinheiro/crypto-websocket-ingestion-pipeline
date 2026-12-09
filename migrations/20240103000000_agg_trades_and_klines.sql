-- Aggregate trades (stream kind aggTrade): the trades of one taker order at one
-- price. Binance numbers them per symbol, so each is stored once per symbol and
-- aggregate trade id.
CREATE TABLE agg_trades (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    stream_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    agg_trade_id BIGINT NOT NULL,
    price NUMERIC NOT NULL,
    quantity NUMERIC NOT NULL,
    first_trade_id BIGINT NOT NULL,
    last_trade_id BIGINT NOT NULL,
    -- The trade time in milliseconds, and as a time value.
    "timestamp" BIGINT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL GENERATED ALWAYS AS (to_timestamp("timestamp" / 1000.0)) STORED,
    is_buyer_maker BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE UNIQUE INDEX uq_agg_trades_symbol_agg_trade_id ON agg_trades (symbol, agg_trade_id);
CREATE INDEX idx_agg_trades_timestamp ON agg_trades ("timestamp");

-- Candles (stream kind kline_1m), stored once they are closed: once per symbol,
-- interval and open time.
CREATE TABLE klines (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    stream_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    "interval" TEXT NOT NULL,
    -- Start and end of the candle in milliseconds, and the start as a time value.
    open_time BIGINT NOT NULL,
    close_time BIGINT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL GENERATED ALWAYS AS (to_timestamp(open_time / 1000.0)) STORED,
    open NUMERIC NOT NULL,
    high NUMERIC NOT NULL,
    low NUMERIC NOT NULL,
    close NUMERIC NOT NULL,
    volume NUMERIC NOT NULL,
    quote_volume NUMERIC NOT NULL,
    taker_buy_volume NUMERIC NOT NULL,
    taker_buy_quote_volume NUMERIC NOT NULL,
    trade_count BIGINT NOT NULL,
    -- -1 when the candle has no trades.
    first_trade_id BIGINT NOT NULL,
    last_trade_id BIGINT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE UNIQUE INDEX uq_klines_symbol_interval_open_time ON klines (symbol, "interval", open_time);
