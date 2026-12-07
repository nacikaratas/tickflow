from __future__ import annotations

import asyncio
import contextlib
import logging
import signal

import asyncpg

from .binance import run_binance
from .buffer import TickBuffer
from .config import Settings
from .simulator import run_simulator
from .status import status_loop
from .tcmb import fetch_rates
from .writer import WriteStats, upsert_fx_rates, writer_loop

log = logging.getLogger(__name__)


async def fx_loop(pool: asyncpg.Pool, url: str, interval: int, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            count = await upsert_fx_rates(pool, await fetch_rates(url))
            log.info("TCMB: stored %d rates", count)
        except Exception as error:
            log.warning("TCMB fetch failed: %s", error)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), interval)


async def load_resume_state(
    pool: asyncpg.Pool,
) -> tuple[dict[str, float], dict[str, int]]:
    """Last price and highest trade id per symbol, so a restarted simulator continues the chart."""
    rows = await pool.fetch(
        """SELECT DISTINCT ON (symbol) symbol, price, trade_id
             FROM ticks WHERE time > now() - INTERVAL '2 days'
            ORDER BY symbol, time DESC"""
    )
    return {r["symbol"]: r["price"] for r in rows}, {r["symbol"]: r["trade_id"] for r in rows}


async def run(settings: Settings) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):  # Windows has no add_signal_handler
            loop.add_signal_handler(sig, stop.set)

    pool = await asyncpg.create_pool(settings.database_url, min_size=2, max_size=4)
    buffer = TickBuffer(settings.queue_capacity, settings.overflow_policy)
    stats = WriteStats()

    if settings.source == "binance":
        producer = run_binance(settings.symbols, buffer.put, stop=stop)
    else:
        prices, ids = await load_resume_state(pool)
        producer = run_simulator(
            settings.symbols,
            buffer.put,
            settings.sim_ticks_per_second,
            settings.sim_seed,
            stop,
            prices,
            ids,
        )
    tasks = [
        asyncio.create_task(producer, name="source"),
        asyncio.create_task(
            writer_loop(
                pool,
                buffer,
                stats,
                settings.batch_max,
                settings.flush_interval_ms / 1000,
                settings.write_retries,
                stop,
            ),
            name="writer",
        ),
        asyncio.create_task(
            status_loop(
                pool,
                settings.instance_name,
                settings.source,
                buffer,
                stats,
                settings.status_interval_seconds,
                stop,
            ),
            name="status",
        ),
    ]
    if settings.fx_enabled:
        tasks.append(
            asyncio.create_task(
                fx_loop(pool, settings.tcmb_url, settings.fx_poll_seconds, stop), name="fx"
            )
        )
    log.info("ingesting %s from %s", ",".join(settings.symbols), settings.source)
    await stop.wait()
    log.info("shutting down: flushing %d buffered ticks", len(buffer))
    for task in tasks:
        if task.get_name() == "source":
            task.cancel()
    await asyncio.wait(tasks, timeout=15)
    for task in tasks:
        task.cancel()
    await pool.close()
