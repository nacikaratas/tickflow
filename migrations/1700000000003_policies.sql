-- Up Migration
-- Refresh: recent windows only. Older buckets are immutable once ticks are compressed/dropped, and
-- real-time aggregation (materialized_only = false) covers the not-yet-materialized head.
SELECT add_continuous_aggregate_policy('candles_1m',
  start_offset => INTERVAL '3 hours', end_offset => INTERVAL '1 minute',
  schedule_interval => INTERVAL '30 seconds');
SELECT add_continuous_aggregate_policy('candles_1h',
  start_offset => INTERVAL '3 days', end_offset => INTERVAL '1 hour',
  schedule_interval => INTERVAL '5 minutes');
SELECT add_continuous_aggregate_policy('candles_1d',
  start_offset => INTERVAL '30 days', end_offset => INTERVAL '1 day',
  schedule_interval => INTERVAL '1 hour');

-- Compression: segment by symbol (one segment = one symbol's ticks, so symbol filters touch only
-- their own segments), order by time so deltas and gorilla XOR are tiny.
ALTER TABLE ticks SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = 'symbol',
  timescaledb.compress_orderby = 'time DESC, trade_id DESC'
);
SELECT add_compression_policy('ticks', compress_after => INTERVAL '1 day');

-- Retention: raw ticks 14 days, 1m candles 180 days. 1h and 1d candles are kept (tiny).
SELECT add_retention_policy('ticks', drop_after => INTERVAL '14 days');
SELECT add_retention_policy('candles_1m', drop_after => INTERVAL '180 days');

-- Down Migration
SELECT remove_retention_policy('candles_1m');
SELECT remove_retention_policy('ticks');
SELECT remove_compression_policy('ticks');
SELECT remove_continuous_aggregate_policy('candles_1d');
SELECT remove_continuous_aggregate_policy('candles_1h');
SELECT remove_continuous_aggregate_policy('candles_1m');
