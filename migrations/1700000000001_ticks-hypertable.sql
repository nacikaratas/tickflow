-- Up Migration
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE symbols (
  symbol      text PRIMARY KEY CHECK (symbol ~ '^[A-Z0-9]{5,12}$'),
  base_asset  text NOT NULL,
  quote_asset text NOT NULL,
  enabled     boolean NOT NULL DEFAULT true
);

-- Raw trades. double precision (not NUMERIC): market prices are measurements, columnar compression
-- stores floats with a gorilla-style codec, and OHLC math stays cheap. No FK to symbols on purpose:
-- the ingest hot path (COPY) must not pay a lookup per row; the gateway validates symbols instead.
CREATE TABLE ticks (
  time           timestamptz      NOT NULL,
  symbol         text             NOT NULL,
  trade_id       bigint           NOT NULL,
  price          double precision NOT NULL CHECK (price > 0),
  quantity       double precision NOT NULL CHECK (quantity > 0),
  is_buyer_maker boolean          NOT NULL
);

SELECT create_hypertable('ticks', 'time', chunk_time_interval => INTERVAL '1 day');

-- A unique index on a hypertable must contain the partitioning column. This is what makes
-- reconnect replays idempotent: INSERT ... ON CONFLICT DO NOTHING drops the duplicates.
CREATE UNIQUE INDEX ticks_symbol_trade_uq ON ticks (symbol, trade_id, time);
-- Serves "latest N ticks of a symbol" and per-symbol range scans.
CREATE INDEX ticks_symbol_time_idx ON ticks (symbol, time DESC);

INSERT INTO symbols (symbol, base_asset, quote_asset) VALUES
  ('BTCUSDT', 'BTC', 'USDT'),
  ('ETHUSDT', 'ETH', 'USDT'),
  ('SOLUSDT', 'SOL', 'USDT'),
  ('BNBUSDT', 'BNB', 'USDT'),
  ('XRPUSDT', 'XRP', 'USDT');

-- Down Migration
DROP TABLE ticks;
DROP TABLE symbols;
