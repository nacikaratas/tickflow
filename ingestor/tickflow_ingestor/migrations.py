from __future__ import annotations

import asyncio
from pathlib import Path

import asyncpg

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"


def up_sql(path: Path) -> str:
    """The `-- Up Migration` half of a node-pg-migrate SQL file (shared with the gateway)."""
    text = path.read_text(encoding="utf-8")
    up = text.split("-- Down Migration", 1)[0]
    return up.replace("-- Up Migration", "", 1)


async def apply_all(conn: asyncpg.Connection, directory: Path = MIGRATIONS_DIR) -> int:
    """Test helper: apply every migration in order inside one transaction, like node-pg-migrate."""
    files = await asyncio.to_thread(lambda: sorted(directory.glob("*.sql")))
    async with conn.transaction():
        for file in files:
            await conn.execute(up_sql(file))
    return len(files)
