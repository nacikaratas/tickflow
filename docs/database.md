# Database design

PostgreSQL 16 + TimescaleDB 2.x, migrations are plain SQL files in `migrations/` (run by node-pg-migrate;
the Python tests apply the very same files). Prices and quantities are `double precision`, FX rates are
`numeric(18,6)` (money-like, exact).

## ER diagram

```mermaid
erDiagram
    symbols ||--o{ ticks : "symbol (validated by the gateway, no FK on the hot path)"
    ticks ||--o{ candles_1m : "continuous aggregate"
    candles_1m ||--o{ candles_1h : "hierarchical aggregate"
    candles_1h ||--o{ candles_1d : "hierarchical aggregate"
    symbols {
        text symbol PK "CHECK ~ '^[A-Z0-9]{5,12}$'"
        text base_asset
        text quote_asset
        boolean enabled
    }
    ticks {
        timestamptz time "hypertable dimension, 1 day chunks"
        text symbol "compress segmentby"
        bigint trade_id "UNIQUE (symbol, trade_id, time)"
        double price "CHECK > 0"
        double quantity "CHECK > 0"
        boolean is_buyer_maker
    }
    candles_1m {
        timestamptz bucket
        text symbol
        double open
        double high
        double low
        double close
        double volume
        bigint trades
    }
    fx_rates {
        date rate_date PK "hypertable, 365 day chunks"
        char3 currency PK
        int unit "CHECK > 0 (JPY is quoted per 100)"
        numeric forex_buying
        numeric forex_selling
    }
    ingestor_status {
        text name PK
        bigint written
        bigint dropped
        int queue_depth
        float ticks_per_sec
    }
```

## Tables and why they look this way

| Object | Decision | Reason |
|---|---|---|
| `ticks` | hypertable, 1-day chunks | A day of ticks fits the cache while it is hot; retention and compression act on whole chunks. |
| `ticks` price/qty type | `double precision` | Market data are measurements; the gorilla/XOR float codec compresses them 12x; OHLC math stays cheap. Money-like values (fx) use `numeric`. |
| `ticks_symbol_trade_uq (symbol, trade_id, time)` | unique | Idempotent replays (ADR 0002). It must contain `time` because `ticks` is partitioned by it. |
| `ticks_symbol_time_idx (symbol, time DESC)` | btree | "latest ticks of a symbol" and per-symbol time ranges. |
| `candles_*_symbol_bucket_idx (symbol, bucket DESC)` | btree on each aggregate | The chart query is `WHERE symbol = $1 ORDER BY bucket DESC LIMIT n`: an index scan that stops after `n` rows (see EXPLAIN below). |
| no FK `ticks.symbol -> symbols` | deliberate | A foreign-key probe per row on the COPY hot path costs throughput; the gateway validates symbols (cached) and the `CHECK` on `symbols.symbol` constrains the format. |
| `candles_1m/1h/1d` | hierarchical continuous aggregates, `materialized_only = false` | 1h is rolled up from 1m, 1d from 1h; the live bucket is computed on read. |
| compression | `segmentby = symbol`, `orderby = time DESC, trade_id DESC`, after 1 day | One segment = one symbol's ticks in time order: tiny deltas, symbol filters skip other segments. |
| retention | ticks 14 d, `candles_1m` 180 d, 1h/1d kept | Raw data is the big thing; aggregates are tiny. |
| `fx_rates` | hypertable by `rate_date`, PK `(currency, rate_date)` | One row per currency per day, upserted idempotently from TCMB. |
| `ingestor_status` | one row per ingestor, upserted every 5 s | Throughput, duplicates and drops are visible in the dashboard without a metrics stack. |

## Measurements

Reproduce with `docker compose up -d && docker compose --profile seed run --rm backfill` then
`python -m tickflow_ingestor bench` and `npm run screenshots` (in `gateway/`).

**Write paths and compression** (`docs/benchmarks.txt`):

```
INSERT one row per round trip                             400 rows/s
executemany INSERT (pipelined)                          6,472 rows/s
INSERT ... SELECT unnest(arrays)                       28,747 rows/s
COPY staging + INSERT ... ON CONFLICT DO NOTHING       30,504 rows/s
COPY staging + anti-join INSERT (production path)      66,258 rows/s
COPY straight into ticks (no dedupe, backfill)         71,646 rows/s

648,000 ticks, 3 days:  150.1 MB -> 12.3 MB  (12.2 x smaller)
hourly candles of one symbol: 26.0 ms from compressed ticks, 1.6 ms from candles_1h
```

**EXPLAIN ANALYZE of the chart query** (full output in `docs/explain-queries.txt`):

```
-- GET /v1/candles?symbol=BTCUSDT&interval=1h&limit=72   -> 0.15 ms (the same 72 bars from raw ticks: 42.8 ms)
Limit
  -> Append
       -> GroupAggregate  (live head: not yet materialised ticks, rolled up on the fly)
       -> Index Scan Backward using candles_1h_symbol_bucket_idx on _materialized_hypertable_3
            Index Cond: (symbol = 'BTCUSDT') AND (bucket < <watermark>)
```

The plan is the real-time aggregation in action: an `Append` of the materialised rows (index scan that
stops after `LIMIT`) and a `GroupAggregate` over only the ticks newer than the refresh watermark.

### Observations (honest notes)

* For `candles_1m` the live-head branch scanned `ticks_time_idx` and filtered the symbol
  (`Rows Removed by Filter`): with five symbols it reads ~5x more tick rows than needed for the newest
  minutes. Cheap at 200 ticks/s (3.8 ms total), but a `(symbol, time)` aware plan would be needed for
  hundreds of symbols; the refresh policy (30 s) keeps the head short.
* Compressed chunks are append-only in spirit: inserting into a compressed chunk works (2.11+) but is
  slower; the compression policy waits 1 day for this reason, and the gateway never writes ticks.
* Equal timestamps: Binance trade times have millisecond resolution, so two trades of one symbol in the
  same millisecond make `first()/last()` ambiguous inside that millisecond. Open/close of such a bar can
  differ by one tick from the exchange's own candle. The simulator emits strictly increasing
  microseconds, which is what the differential tests rely on.
* A bug caught by the integration tests: `pg` parses `date` columns into a JS `Date` at local midnight,
  so `toISOString()` shifted the TCMB rate date by one day on a UTC+3 machine. The date is now selected
  as text (`to_char`).
