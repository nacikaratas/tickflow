from __future__ import annotations

import os
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from tickflow_ingestor.migrations import apply_all
from tickflow_ingestor.models import Tick

# Ryuk (the reaper sidecar) cannot publish its port on some Docker Desktop setups; the fixture
# below stops its own container, so the reaper is optional.
os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")

IMAGE = "timescale/timescaledb:latest-pg16"


@pytest.fixture(scope="session")
def timescale() -> Iterator[str]:
    """One real TimescaleDB for the whole session; each test gets a clean schema via TRUNCATE."""
    with PostgresContainer(IMAGE, username="tf", password="tf", dbname="tf") as pg:
        yield pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def _schema(timescale: str) -> None:
    conn = await asyncpg.connect(timescale)
    try:
        await apply_all(conn)
    finally:
        await conn.close()


@pytest_asyncio.fixture(loop_scope="session")
async def pool(timescale: str, _schema: None) -> AsyncIterator[asyncpg.Pool]:
    pool = await asyncpg.create_pool(timescale, min_size=1, max_size=4)
    await pool.execute("TRUNCATE ticks, fx_rates, ingestor_status")
    yield pool
    await pool.close()


def make_tick(i: int, symbol: str = "BTCUSDT", price: float = 100.0, qty: float = 1.0) -> Tick:
    return Tick(
        time=datetime(2030, 1, 1, 12, 0, 0, tzinfo=UTC).replace(microsecond=i),
        symbol=symbol,
        trade_id=i,
        price=price,
        quantity=qty,
        is_buyer_maker=bool(i % 2),
    )
