from __future__ import annotations

import asyncio
import contextlib
import logging
import time

import asyncpg

from .buffer import TickBuffer
from .writer import WriteStats

log = logging.getLogger(__name__)

UPSERT = """
INSERT INTO ingestor_status (name, source, received, written, duplicates, dropped, queue_depth,
                             ticks_per_sec, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
ON CONFLICT (name) DO UPDATE SET source = EXCLUDED.source, received = EXCLUDED.received,
  written = EXCLUDED.written, duplicates = EXCLUDED.duplicates, dropped = EXCLUDED.dropped,
  queue_depth = EXCLUDED.queue_depth, ticks_per_sec = EXCLUDED.ticks_per_sec, updated_at = now()
"""


async def status_loop(
    pool: asyncpg.Pool,
    name: str,
    source: str,
    buffer: TickBuffer,
    stats: WriteStats,
    interval: float,
    stop: asyncio.Event,
) -> None:
    last_written, last_at = 0, time.monotonic()
    while not stop.is_set():
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), interval)
        now = time.monotonic()
        rate = (stats.written - last_written) / max(now - last_at, 1e-9)
        last_written, last_at = stats.written, now
        try:
            await pool.execute(
                UPSERT,
                name,
                source,
                buffer.accepted,
                stats.written,
                stats.duplicates,
                stats.dropped + buffer.dropped,
                len(buffer),
                rate,
            )
        except (asyncpg.PostgresError, OSError) as error:
            log.warning("status update failed: %s", error)
        else:
            log.info(
                "ingest: %.0f ticks/s written=%d dupes=%d dropped=%d queue=%d",
                rate,
                stats.written,
                stats.duplicates,
                stats.dropped + buffer.dropped,
                len(buffer),
            )
