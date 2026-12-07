# ADR 0001: TimescaleDB (hypertable + continuous aggregates) instead of plain PostgreSQL partitions

**Status:** accepted

## Context
tickflow stores every trade (hundreds per second per symbol on a busy venue) and serves OHLCV candles
at three timeframes, with the newest candle updating live. We need cheap range deletes (retention),
small storage for old data, and chart reads that do not scan raw ticks.

## Options
1. **Plain PostgreSQL**, declarative partitioning by day, a cron job that rolls candles into tables.
2. **TimescaleDB**: hypertable (automatic daily chunks), native compression, continuous aggregates with
   real-time head, policies as background jobs.
3. A dedicated TSDB (ClickHouse, QuestDB, InfluxDB).

## Decision
TimescaleDB. It is still PostgreSQL (same SQL, same drivers, `LISTEN/NOTIFY`, Testcontainers images), so
the rest of the stack stays boring, but the three problems above become configuration:

* `create_hypertable('ticks', 'time', chunk_time_interval => '1 day')`: chunks are created on insert,
  `drop_chunks` retention is a metadata operation.
* `ALTER TABLE ticks SET (timescaledb.compress, compress_segmentby = 'symbol', ...)`: measured
  **12.2x** smaller (150 MB -> 12.3 MB for 648k ticks, `docs/benchmarks.txt`).
* **Hierarchical continuous aggregates** `candles_1m <- ticks`, `candles_1h <- candles_1m`,
  `candles_1d <- candles_1h` with `materialized_only = false`: refreshed incrementally by policy and
  the not-yet-materialised head is computed on read, so the live bar is always correct. A one-hour
  chart read is 1.6 ms from the aggregate vs 26 ms aggregating compressed ticks.

## Consequences
* (+) Candles are a *view*: no hand-written roll-up job, no drift between ticks and candles. The
  gateway's differential test compares the aggregates with a pure TypeScript reference.
* (+) One database to run, back up and test.
* (-) Vendor extension: the Docker image (`timescale/timescaledb`) is required, managed offerings differ
  in which features they allow (compression policies need the Timescale licence tier, free to
  self-host).
* (-) Unique indexes must contain the partition column (`time`): idempotency key is
  `(symbol, trade_id, time)`, see ADR 0002.
* (-) Real-time aggregation scans raw ticks of the newest bucket(s); see "Observations" in
  `docs/database.md` for the plan and the cost.
* Rejected 3: ClickHouse would be faster for huge scans, but costs a second SQL dialect, a second
  driver and no `LISTEN/NOTIFY`; at this scale PostgreSQL is not the bottleneck.
