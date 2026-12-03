-- Schema for the crypto-stream pipeline.
-- Runs automatically the first time the Postgres container starts.

-- Raw trade events, one row per trade (Part 3: database)
CREATE TABLE IF NOT EXISTS trades (
    trade_id     TEXT PRIMARY KEY,              -- e.g. "BTC-USD-123456", unique per trade
    event_time   TIMESTAMPTZ NOT NULL,          -- when the trade happened (exchange time, UTC)
    symbol       TEXT NOT NULL,                 -- category: BTC-USD / ETH-USD / SOL-USD
    side         TEXT NOT NULL,                 -- category: BUY / SELL (taker side)
    price        DOUBLE PRECISION NOT NULL,     -- trade price in USD
    size         DOUBLE PRECISION NOT NULL,     -- amount of coin traded
    notional     DOUBLE PRECISION NOT NULL,     -- price * size in USD
    source       TEXT NOT NULL,                 -- "coinbase" (live) or "synthetic" (fallback)
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now()  -- when the consumer stored it
);

-- Speeds up "last N minutes" queries from the dashboard
CREATE INDEX IF NOT EXISTS idx_trades_event_time ON trades (event_time);
CREATE INDEX IF NOT EXISTS idx_trades_symbol_time ON trades (symbol, event_time);

-- Per-minute aggregates per symbol, maintained by the stream processor (Part 4)
CREATE TABLE IF NOT EXISTS minute_stats (
    minute        TIMESTAMPTZ NOT NULL,         -- start of the 1-minute tumbling window
    symbol        TEXT NOT NULL,
    trade_count   INTEGER NOT NULL,
    volume        DOUBLE PRECISION NOT NULL,    -- total coin size in the window
    notional      DOUBLE PRECISION NOT NULL,    -- total USD traded in the window
    buy_notional  DOUBLE PRECISION NOT NULL,    -- USD traded by aggressive buyers
    vwap          DOUBLE PRECISION NOT NULL,    -- sum(price * size) / sum(size)
    high          DOUBLE PRECISION NOT NULL,
    low           DOUBLE PRECISION NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (minute, symbol)                -- one row per minute per coin
);

-- Trades flagged by the processor's rules (Part 4 + extension B)
--   LARGE_TRADE : notional above a fixed USD threshold
--   SIZE_ANOMALY: log(notional) more than Z standard deviations above the
--                 symbol's rolling mean (sequential anomaly detection)
CREATE TABLE IF NOT EXISTS trade_alerts (
    trade_id     TEXT NOT NULL,
    alert_type   TEXT NOT NULL,
    event_time   TIMESTAMPTZ NOT NULL,
    symbol       TEXT NOT NULL,
    side         TEXT NOT NULL,
    price        DOUBLE PRECISION NOT NULL,
    size         DOUBLE PRECISION NOT NULL,
    notional     DOUBLE PRECISION NOT NULL,
    zscore       DOUBLE PRECISION,              -- only set for SIZE_ANOMALY
    alert_time   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (trade_id, alert_type)
);

CREATE INDEX IF NOT EXISTS idx_alerts_event_time ON trade_alerts (event_time);
