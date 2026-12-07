# ADR 0002: Write path = COPY into a staging table, then an anti-join INSERT

**Status:** accepted (revised after measuring)

## Context
The ingestor must write thousands of ticks per second, and a reconnect can replay trades that were
already stored, so the write has to be **idempotent**. The brief suggested `COPY`.

## What was measured
200,000 ticks, one connection, TimescaleDB in Docker (`python -m tickflow_ingestor bench`):

| Strategy | rows/s |
|---|---:|
| one `INSERT` per round trip | 400 |
| `executemany` INSERT | 6,472 |
| `INSERT ... SELECT unnest(arrays)` + `ON CONFLICT DO NOTHING` | 28,747 |
| COPY -> staging -> `INSERT ... ON CONFLICT DO NOTHING` | 30,504 |
| **COPY -> staging -> anti-join `INSERT`** | **66,258** |
| COPY straight into `ticks` (no dedupe) | 71,646 |

`COPY` into the staging table alone runs at ~300k rows/s. The first idempotent version
(`ON CONFLICT DO NOTHING`) wasted two thirds of that: the speculative-insert path of a hypertable is
slow per row.

## Decision
```sql
CREATE TEMP TABLE IF NOT EXISTS tick_stage (LIKE ticks) ON COMMIT DELETE ROWS;   -- once per session
COPY tick_stage ...;                                                              -- binary, via asyncpg
INSERT INTO ticks
SELECT s.* FROM tick_stage s
 WHERE NOT EXISTS (SELECT 1 FROM ticks t
                    WHERE t.time >= (SELECT min(time) FROM tick_stage)
                      AND t.symbol = s.symbol AND t.trade_id = s.trade_id AND t.time = s.time);
SELECT pg_notify('tick_batch', ...);                                              -- same transaction
```
The probe is bounded by `min(stage.time)`: a duplicate of a staged row has the same `time`, so the bound
is exact, and TimescaleDB excludes every older chunk. The unique index `(symbol, trade_id, time)`
remains as the last line of defence; a race between two writers would raise 23505 and the writer's
retry would then see the row and skip it.

The `NOTIFY` is issued inside the same transaction: listeners only hear about batches that are
committed and visible.

## Consequences
* (+) 2.2x the throughput of the `ON CONFLICT` variant while keeping idempotency, at ~66k rows/s per
  connection, two orders of magnitude above the simulated 200 ticks/s and well above Binance's
  combined trade stream for five symbols.
* (-) Dedup relies on the `time` of a replayed trade being identical (true: it is the exchange's
  trade time).
* (-) Not safe against *concurrent* writers without the retry; the system runs one ingestor per
  symbol set, and the unique index turns a race into a retried error instead of a duplicate.
