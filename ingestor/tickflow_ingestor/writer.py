from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, field

import asyncpg

from .buffer import TickBuffer
from .models import Conn, FxRate, Tick

log = logging.getLogger(__name__)

NOTIFY_CHANNEL = "tick_batch"
TICK_COLUMNS = ["time", "symbol", "trade_id", "price", "quantity", "is_buyer_maker"]

# Session-level staging table: COPY lands here (no indexes, no conflict checks, minimal WAL), then
# one INSERT ... SELECT moves rows into the hypertable. ON COMMIT DELETE ROWS empties the stage for
# the next batch without recreating it.
CREATE_STAGE = """
CREATE TEMP TABLE IF NOT EXISTS tick_stage (LIKE ticks INCLUDING DEFAULTS)
ON COMMIT DELETE ROWS
"""
# Idempotent merge by anti-join. Measured ~2.5x faster than INSERT ... ON CONFLICT DO NOTHING on a
# hypertable (docs/benchmarks.txt). A duplicate of a staged row has the same `time`, so bounding the
# probe at min(stage.time) is exact and lets TimescaleDB skip all older chunks. The unique index
# stays as the last line of defence if two writers ever race.
MERGE_STAGE = """
INSERT INTO ticks
SELECT s.* FROM tick_stage s
 WHERE NOT EXISTS (
   SELECT 1 FROM ticks t
    WHERE t.time >= (SELECT min(time) FROM tick_stage)
      AND t.symbol = s.symbol AND t.trade_id = s.trade_id AND t.time = s.time)
"""


@dataclass(slots=True)
class WriteStats:
    received: int = 0
    written: int = 0
    duplicates: int = 0
    dropped: int = 0
    batches: int = 0
    failed_batches: int = 0
    recent: list[float] = field(default_factory=list)


def batch_summary(batch: list[Tick]) -> str:
    """Payload for NOTIFY: last price and count per symbol, well under the 8000-byte limit."""
    latest: dict[str, tuple[float, int, int]] = {}
    for tick in batch:
        _, count, _ = latest.get(tick.symbol, (0.0, 0, 0))
        latest[tick.symbol] = (tick.price, count + 1, int(tick.time.timestamp() * 1000))
    return json.dumps({s: {"p": p, "n": n, "t": t} for s, (p, n, t) in latest.items()})


async def write_batch(conn: Conn, batch: list[Tick], notify: bool = True) -> int:
    """COPY a batch through the staging table. Returns how many rows were really inserted."""
    if not batch:
        return 0
    async with conn.transaction():
        await conn.execute(CREATE_STAGE)
        await conn.copy_records_to_table(
            "tick_stage", records=[t.as_record() for t in batch], columns=TICK_COLUMNS
        )
        status = await conn.execute(MERGE_STAGE)  # e.g. "INSERT 0 4987"
        inserted = int(status.rsplit(" ", 1)[-1])
        if notify:
            await conn.execute("SELECT pg_notify($1, $2)", NOTIFY_CHANNEL, batch_summary(batch))
    return inserted


async def upsert_fx_rates(pool: asyncpg.Pool, rates: list[FxRate]) -> int:
    if not rates:
        return 0
    sql = """
    INSERT INTO fx_rates (rate_date, currency, unit, forex_buying, forex_selling,
                          banknote_buying, banknote_selling)
    VALUES ($1, $2, $3, $4, $5, $6, $7)
    ON CONFLICT (currency, rate_date) DO UPDATE
       SET unit = EXCLUDED.unit, forex_buying = EXCLUDED.forex_buying,
           forex_selling = EXCLUDED.forex_selling, banknote_buying = EXCLUDED.banknote_buying,
           banknote_selling = EXCLUDED.banknote_selling, fetched_at = now()
    """
    async with pool.acquire() as conn:
        await conn.executemany(
            sql,
            [
                (
                    r.rate_date,
                    r.currency,
                    r.unit,
                    r.forex_buying,
                    r.forex_selling,
                    r.banknote_buying,
                    r.banknote_selling,
                )
                for r in rates
            ],
        )
    return len(rates)


async def writer_loop(
    pool: asyncpg.Pool,
    buffer: TickBuffer,
    stats: WriteStats,
    batch_max: int,
    flush_interval: float,
    retries: int,
    stop: asyncio.Event,
) -> None:
    """Drain the buffer in batches. Flushes when ``batch_max`` ticks are ready or the interval ends,
    whichever comes first. A failing batch is retried with backoff, then dropped and counted."""
    async with pool.acquire() as conn:
        while not (stop.is_set() and len(buffer) == 0):
            batch = await buffer.drain(batch_max, flush_interval)
            if not batch:
                continue
            attempt = 0
            while True:
                try:
                    inserted = await write_batch(conn, batch)
                except (asyncpg.PostgresError, OSError) as error:
                    attempt += 1
                    stats.failed_batches += 1
                    if attempt > retries:
                        stats.dropped += len(batch)
                        log.error(
                            "dropping batch of %d after %d attempts: %s", len(batch), attempt, error
                        )
                        break
                    delay = min(0.2 * 2**attempt, 5.0)
                    log.warning("write failed (%s); retry %d in %.1fs", error, attempt, delay)
                    await asyncio.sleep(delay)
                    continue
                stats.batches += 1
                stats.written += inserted
                stats.duplicates += len(batch) - inserted
                break
