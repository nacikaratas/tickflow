from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from tests.conftest import make_tick
from tests.test_sources import TCMB_XML
from tickflow_ingestor.backfill import backfill
from tickflow_ingestor.buffer import TickBuffer
from tickflow_ingestor.simulator import generate_history
from tickflow_ingestor.tcmb import parse_tcmb
from tickflow_ingestor.writer import WriteStats, upsert_fx_rates, write_batch, writer_loop

pytestmark = pytest.mark.integration


async def count(pool: asyncpg.Pool) -> int:
    return int(await pool.fetchval("SELECT count(*) FROM ticks"))


async def test_copy_batch_lands_in_the_hypertable(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        inserted = await write_batch(conn, [make_tick(i) for i in range(1, 1001)])
    assert inserted == 1000
    assert await count(pool) == 1000


async def test_replayed_trades_are_deduplicated(pool: asyncpg.Pool) -> None:
    batch = [make_tick(i) for i in range(1, 101)]
    async with pool.acquire() as conn:
        assert await write_batch(conn, batch) == 100
        replay = batch[50:] + [make_tick(i) for i in range(101, 111)]
        assert await write_batch(conn, replay) == 10  # only the 10 new ones
    assert await count(pool) == 110


async def test_staging_table_is_empty_between_batches(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        await write_batch(conn, [make_tick(1)])
        assert await conn.fetchval("SELECT count(*) FROM tick_stage") == 0


async def test_check_constraints_reject_bad_rows_and_roll_back_the_batch(
    pool: asyncpg.Pool,
) -> None:
    bad = [make_tick(1), make_tick(2, price=-5.0)]
    async with pool.acquire() as conn:
        with pytest.raises(asyncpg.CheckViolationError):
            await write_batch(conn, bad)
    assert await count(pool) == 0  # all-or-nothing


async def test_notify_carries_per_symbol_summary(pool: asyncpg.Pool) -> None:
    received: asyncio.Queue[str] = asyncio.Queue()

    def on_notify(_conn: object, _pid: int, _channel: str, payload: object) -> None:
        received.put_nowait(str(payload))

    listener = await pool.acquire()
    await listener.add_listener("tick_batch", on_notify)
    try:
        async with pool.acquire() as conn:
            await write_batch(conn, [make_tick(1, price=10), make_tick(2, price=12)])
        payload = json.loads(await asyncio.wait_for(received.get(), 5))
        assert payload["BTCUSDT"]["p"] == 12 and payload["BTCUSDT"]["n"] == 2
    finally:
        await listener.remove_listener("tick_batch", on_notify)
        await pool.release(listener)


async def test_writer_loop_flushes_buffer_and_stops_cleanly(pool: asyncpg.Pool) -> None:
    buf = TickBuffer(10_000)
    stats = WriteStats()
    stop = asyncio.Event()
    task = asyncio.create_task(writer_loop(pool, buf, stats, 500, 0.05, 2, stop))
    for i in range(1, 2001):
        await buf.put(make_tick(i))
    await asyncio.sleep(0.5)
    stop.set()
    await asyncio.wait_for(task, 5)
    assert stats.written == 2000 and stats.duplicates == 0
    assert stats.batches >= 4  # batch_max = 500
    assert await count(pool) == 2000


async def test_writer_loop_counts_and_survives_a_poison_batch(pool: asyncpg.Pool) -> None:
    buf = TickBuffer(100)
    stats = WriteStats()
    stop = asyncio.Event()
    task = asyncio.create_task(writer_loop(pool, buf, stats, 10, 0.05, 0, stop))
    await buf.put(make_tick(1, price=-1.0))  # violates CHECK, retries = 0 -> dropped
    await asyncio.sleep(0.3)
    await buf.put(make_tick(2))
    await asyncio.sleep(0.3)
    stop.set()
    await asyncio.wait_for(task, 5)
    assert stats.dropped == 1 and stats.written == 1
    assert await count(pool) == 1


async def test_candles_match_a_reference_computation(pool: asyncpg.Pool) -> None:
    start = datetime(2030, 3, 1, 0, 0, tzinfo=UTC)
    ticks = list(
        generate_history(["BTCUSDT", "ETHUSDT"], start, start + timedelta(hours=3), 1.0, 5)
    )
    async with pool.acquire() as conn:
        await write_batch(conn, ticks, notify=False)
        for view in ("candles_1m", "candles_1h"):
            await conn.execute(
                f"CALL refresh_continuous_aggregate('{view}', '2030-02-28', '2030-03-03')"
            )
    for symbol in ("BTCUSDT", "ETHUSDT"):
        mine = [t for t in ticks if t.symbol == symbol]
        by_minute: dict[datetime, list[float]] = {}
        for t in mine:
            by_minute.setdefault(t.time.replace(second=0, microsecond=0), []).append(t.price)
        rows = await pool.fetch(
            "SELECT bucket, open, high, low, close FROM candles_1m WHERE symbol = $1 AND bucket >= $2 "
            "ORDER BY bucket",
            symbol,
            start,
        )
        assert len(rows) == len(by_minute) == 180
        for row in rows:
            prices = by_minute[row["bucket"]]
            assert (row["open"], row["close"]) == (prices[0], prices[-1])
            assert (row["high"], row["low"]) == (max(prices), min(prices))
        hour = await pool.fetchrow(
            "SELECT open, high, low, close, trades FROM candles_1h WHERE symbol = $1 AND bucket = $2",
            symbol,
            start,
        )
        first_hour = [t.price for t in mine if t.time < start + timedelta(hours=1)]
        assert hour is not None
        assert (hour["open"], hour["close"]) == (first_hour[0], first_hour[-1])
        assert (hour["high"], hour["low"]) == (max(first_hour), min(first_hour))
        assert hour["trades"] == len(first_hour)


async def test_realtime_aggregation_sees_unrefreshed_ticks(pool: asyncpg.Pool) -> None:
    # beyond the watermark left by the refreshes above, i.e. the 'live head' of the aggregate
    now = datetime(2031, 1, 1, 12, 0, 5, tzinfo=UTC)
    ticks = [make_tick(i + 1, price=100 + i) for i in range(5)]
    ticks = [
        t.__class__(now + timedelta(milliseconds=i), t.symbol, 9000 + i, t.price, 1.0, False)
        for i, t in enumerate(ticks)
    ]
    async with pool.acquire() as conn:
        await write_batch(conn, ticks, notify=False)
    row = await pool.fetchrow(
        "SELECT open, close, trades FROM candles_1m WHERE symbol = 'BTCUSDT' AND bucket = date_trunc('minute', $1::timestamptz)",
        now,
    )
    assert row is not None and (row["open"], row["close"], row["trades"]) == (100, 104, 5)


async def test_fx_upsert_is_idempotent(pool: asyncpg.Pool) -> None:
    rates = parse_tcmb(TCMB_XML)
    await upsert_fx_rates(pool, rates)
    await upsert_fx_rates(pool, rates)
    assert await pool.fetchval("SELECT count(*) FROM fx_rates") == 2
    selling = await pool.fetchval("SELECT forex_selling FROM fx_rates WHERE currency = 'USD'")
    assert str(selling) == "42.180000"


async def test_backfill_loads_history_and_refreshes_every_level(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        rows, _ = await backfill(
            conn,
            ["BTCUSDT"],
            hours=2,
            rate_per_symbol=2.0,
            seed=3,
            end=datetime(2030, 6, 1, 12, tzinfo=UTC),
        )
    assert rows == 2 * 3600 * 2
    assert (
        await pool.fetchval("SELECT count(*) FROM candles_1m WHERE bucket >= '2030-06-01'") >= 120
    )
    assert await pool.fetchval("SELECT count(*) FROM candles_1d WHERE bucket >= '2030-06-01'") >= 1
