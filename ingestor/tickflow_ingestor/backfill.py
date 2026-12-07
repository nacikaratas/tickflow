from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta

from .models import Conn, Tick
from .simulator import generate_history
from .writer import write_batch

CHUNK = 20_000


async def backfill(
    conn: Conn,
    symbols: list[str],
    hours: float,
    rate_per_symbol: float,
    seed: int,
    end: datetime | None = None,
) -> tuple[int, float]:
    """Load synthetic history with COPY and refresh the aggregates. Returns (rows, seconds)."""
    end = end or datetime.now(UTC) - timedelta(seconds=30)
    start = end - timedelta(hours=hours)
    started = time.perf_counter()
    total = 0
    batch: list[Tick] = []
    for tick in generate_history(symbols, start, end, rate_per_symbol, seed):
        batch.append(tick)
        if len(batch) >= CHUNK:
            total += await write_batch(conn, batch, notify=False)
            batch = []
    total += await write_batch(conn, batch, notify=False)
    elapsed = time.perf_counter() - started
    await refresh_candles(conn, start, end)
    return total, elapsed


async def refresh_candles(conn: Conn, start: datetime, end: datetime) -> None:
    """Bottom-up, because each level is built from the one below."""
    window_start = start - timedelta(days=1)
    for view in ("candles_1m", "candles_1h", "candles_1d"):
        await conn.execute(
            f"CALL refresh_continuous_aggregate('{view}', $1::timestamptz, $2::timestamptz)",
            window_start,
            end + timedelta(days=1),
        )
