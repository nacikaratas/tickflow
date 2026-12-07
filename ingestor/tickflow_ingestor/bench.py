from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg

from .backfill import CHUNK, refresh_candles
from .migrations import apply_all
from .models import Tick
from .simulator import generate_history
from .writer import CREATE_STAGE, TICK_COLUMNS, write_batch

SCRATCH = "tickflow_bench"
SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"]
INSERT_SQL = "INSERT INTO ticks VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING"
UNNEST_SQL = (
    "INSERT INTO ticks SELECT * FROM unnest($1::timestamptz[], $2::text[], $3::bigint[],"
    " $4::float8[], $5::float8[], $6::bool[]) ON CONFLICT DO NOTHING"
)


def _ticks(n: int, seed: int = 1) -> list[Tick]:
    start = datetime(2031, 1, 1, tzinfo=UTC)
    rate = 20.0
    seconds = n / (rate * len(SYMBOLS)) + 1
    out = list(generate_history(SYMBOLS, start, start + timedelta(seconds=seconds), rate, seed))
    return out[:n]


async def _rate(label: str, rows: int, fn) -> str:  # type: ignore[no-untyped-def]
    started = time.perf_counter()
    await fn()
    took = time.perf_counter() - started
    return f"  {label:<52} {rows:>9,} rows  {took:>7.2f} s  {rows / took:>11,.0f} rows/s"


async def run_bench(admin_url: str, out: Path) -> str:
    admin = await asyncpg.connect(admin_url)
    await admin.execute(f"DROP DATABASE IF EXISTS {SCRATCH}")
    await admin.execute(f"CREATE DATABASE {SCRATCH}")
    url = admin_url.rsplit("/", 1)[0] + f"/{SCRATCH}"
    conn = await asyncpg.connect(url)
    await apply_all(conn)
    lines: list[str] = []

    # ---- 1. write paths -------------------------------------------------------------------
    lines.append("1. Write throughput into the ticks hypertable (single connection, same data)\n")
    ticks = _ticks(200_000)
    small = ticks[:5_000]

    async def row_by_row() -> None:
        for t in small:
            await conn.execute(INSERT_SQL, *t.as_record())

    async def many() -> None:
        await conn.executemany(INSERT_SQL, [t.as_record() for t in ticks[:50_000]])

    async def unnest() -> None:
        for i in range(0, len(ticks), CHUNK):
            part = ticks[i : i + CHUNK]
            await conn.execute(
                UNNEST_SQL,
                [t.time for t in part],
                [t.symbol for t in part],
                [t.trade_id for t in part],
                [t.price for t in part],
                [t.quantity for t in part],
                [t.is_buyer_maker for t in part],
            )

    async def copy_direct() -> None:
        for i in range(0, len(ticks), CHUNK):
            await conn.copy_records_to_table(
                "ticks", records=[t.as_record() for t in ticks[i : i + CHUNK]], columns=TICK_COLUMNS
            )

    async def copy_on_conflict() -> None:
        for i in range(0, len(ticks), CHUNK):
            async with conn.transaction():
                await conn.execute(CREATE_STAGE)
                await conn.copy_records_to_table(
                    "tick_stage",
                    records=[t.as_record() for t in ticks[i : i + CHUNK]],
                    columns=TICK_COLUMNS,
                )
                await conn.execute(
                    "INSERT INTO ticks SELECT * FROM tick_stage ON CONFLICT DO NOTHING"
                )

    async def copy() -> None:
        for i in range(0, len(ticks), CHUNK):
            await write_batch(conn, ticks[i : i + CHUNK], notify=False)

    for label, rows, fn in [
        ("INSERT one row per round trip", len(small), row_by_row),
        ("executemany INSERT (pipelined)", 50_000, many),
        ("INSERT ... SELECT unnest(arrays)", len(ticks), unnest),
        ("COPY staging + INSERT ... ON CONFLICT DO NOTHING", len(ticks), copy_on_conflict),
        ("COPY staging + anti-join INSERT (production path)", len(ticks), copy),
        ("COPY straight into ticks (no dedupe, backfill)", len(ticks), copy_direct),
    ]:
        await conn.execute("TRUNCATE ticks")
        lines.append(await _rate(label, rows, fn))

    # ---- 2. compression --------------------------------------------------------------------
    lines.append(
        "\n2. Columnar compression (3 days, 5 symbols, 0.5 ticks/s per symbol = 648,000 ticks)\n"
    )
    await conn.execute("TRUNCATE ticks")
    end = datetime(2031, 1, 4, tzinfo=UTC)
    batch: list[Tick] = []
    for t in generate_history(SYMBOLS, end - timedelta(days=3), end, 0.5, 7):
        batch.append(t)
        if len(batch) >= CHUNK:
            await write_batch(conn, batch, notify=False)
            batch = []
    await write_batch(conn, batch, notify=False)
    await conn.execute("ANALYZE ticks")
    raw = await conn.fetchval("SELECT hypertable_size('ticks')")
    await conn.execute(
        "SELECT compress_chunk(c) FROM show_chunks('ticks') c WHERE NOT (SELECT is_compressed "
        "FROM timescaledb_information.chunks i WHERE format('%I.%I', i.chunk_schema, i.chunk_name)"
        "::regclass = c::regclass)"
    )
    stats = await conn.fetchrow(
        "SELECT sum(before_compression_total_bytes) AS before,"
        " sum(after_compression_total_bytes) AS"
        " after FROM chunk_compression_stats('ticks')"
    )
    assert stats is not None
    before, after = float(stats["before"]), float(stats["after"])
    lines.append(f"  hypertable size uncompressed : {raw / 1e6:8.1f} MB")
    lines.append(f"  chunk bytes before compress  : {before / 1e6:8.1f} MB")
    lines.append(f"  chunk bytes after compress   : {after / 1e6:8.1f} MB")
    lines.append(f"  compression ratio            : {before / after:8.1f} x")

    # ---- 3. continuous aggregate vs raw ticks ----------------------------------------------
    lines.append(
        "\n3. Same chart query: hourly candles of one symbol, from raw ticks vs candles_1h\n"
    )
    await refresh_candles(conn, end - timedelta(days=3), end)
    raw_sql = (
        "SELECT time_bucket('1 hour', time) b, first(price, time), max(price), min(price),"
        " last(price, time), sum(quantity) FROM ticks WHERE symbol = 'BTCUSDT'"
        " GROUP BY 1 ORDER BY 1"
    )
    agg_sql = "SELECT * FROM candles_1h WHERE symbol = 'BTCUSDT' ORDER BY bucket"
    for label, sql in [("aggregate over compressed ticks", raw_sql), ("read candles_1h", agg_sql)]:
        best = 1e9
        for _ in range(5):
            started = time.perf_counter()
            result = await conn.fetch(sql)
            best = min(best, time.perf_counter() - started)
        lines.append(f"  {label:<34} {len(result):>4} bars  {best * 1000:8.2f} ms (best of 5)")

    await conn.close()
    await admin.execute(f"DROP DATABASE {SCRATCH}")
    await admin.close()
    text = "\n".join(lines) + "\n"
    await asyncio.to_thread(out.write_text, text, encoding="utf-8")
    return text
