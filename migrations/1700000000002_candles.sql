-- Up Migration
-- 1 minute candles straight from the raw ticks. WITH NO DATA: the refresh policy (or an explicit
-- refresh) fills it, so the migration itself is fast and can run inside a transaction.
CREATE MATERIALIZED VIEW candles_1m
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket(INTERVAL '1 minute', time) AS bucket,
       symbol,
       first(price, time)  AS open,
       max(price)          AS high,
       min(price)          AS low,
       last(price, time)   AS close,
       sum(quantity)       AS volume,
       count(*)            AS trades
  FROM ticks
 GROUP BY 1, 2
  WITH NO DATA;

-- Hierarchical continuous aggregates: 1h is built from 1m, 1d from 1h. Rolling up candles instead of
-- re-reading ticks makes the higher timeframes orders of magnitude cheaper to maintain.
CREATE MATERIALIZED VIEW candles_1h
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket(INTERVAL '1 hour', bucket) AS bucket,
       symbol,
       first(open, bucket) AS open,
       max(high)           AS high,
       min(low)            AS low,
       last(close, bucket) AS close,
       sum(volume)         AS volume,
       sum(trades)::bigint AS trades
  FROM candles_1m
 GROUP BY 1, 2
  WITH NO DATA;

CREATE MATERIALIZED VIEW candles_1d
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket(INTERVAL '1 day', bucket) AS bucket,
       symbol,
       first(open, bucket) AS open,
       max(high)           AS high,
       min(low)            AS low,
       last(close, bucket) AS close,
       sum(volume)         AS volume,
       sum(trades)::bigint AS trades
  FROM candles_1h
 GROUP BY 1, 2
  WITH NO DATA;

CREATE INDEX candles_1m_symbol_bucket_idx ON candles_1m (symbol, bucket DESC);
CREATE INDEX candles_1h_symbol_bucket_idx ON candles_1h (symbol, bucket DESC);
CREATE INDEX candles_1d_symbol_bucket_idx ON candles_1d (symbol, bucket DESC);

-- Down Migration
DROP MATERIALIZED VIEW candles_1d;
DROP MATERIALIZED VIEW candles_1h;
DROP MATERIALIZED VIEW candles_1m;
