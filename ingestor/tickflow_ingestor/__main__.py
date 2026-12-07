from __future__ import annotations

import argparse
import asyncio
import logging
from pathlib import Path

import asyncpg

from .app import run
from .backfill import backfill
from .bench import run_bench
from .config import Settings
from .migrations import apply_all


async def _backfill(settings: Settings, hours: float, rate: float) -> None:
    conn = await asyncpg.connect(settings.database_url)
    try:
        rows, seconds = await backfill(conn, settings.symbols, hours, rate, settings.sim_seed)
        print(
            f"backfilled {rows:,} ticks in {seconds:.2f}s ({rows / seconds:,.0f} rows/s via COPY)"
        )
    finally:
        await conn.close()


async def _migrate(settings: Settings) -> None:
    conn = await asyncpg.connect(settings.database_url)
    try:
        print(f"applied {await apply_all(conn)} migration files")
    finally:
        await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(prog="tickflow_ingestor")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("run", help="ingest continuously (simulated or Binance)")
    bf = sub.add_parser("backfill", help="bulk-load synthetic history with COPY")
    bf.add_argument("--hours", type=float, default=72.0)
    bf.add_argument("--rate", type=float, default=0.5, help="ticks per second per symbol")
    bn = sub.add_parser("bench", help="write-path and compression benchmark on a scratch database")
    bn.add_argument("--out", default="benchmarks.txt")
    sub.add_parser("migrate-dev", help="apply ../migrations without node-pg-migrate (dev only)")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    settings = Settings()
    if args.command == "run":
        asyncio.run(run(settings))
    elif args.command == "backfill":
        asyncio.run(_backfill(settings, args.hours, args.rate))
    elif args.command == "bench":
        admin = settings.database_url.rsplit("/", 1)[0] + "/postgres"
        print(asyncio.run(run_bench(admin, Path(args.out))))
    else:
        asyncio.run(_migrate(settings))


if __name__ == "__main__":
    main()
