from __future__ import annotations

import asyncio
import json
import logging
import random
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import websockets

from .models import Tick

log = logging.getLogger(__name__)

BINANCE_WS = "wss://stream.binance.com:9443/stream"


def stream_url(symbols: list[str], base: str = BINANCE_WS) -> str:
    streams = "/".join(f"{s.lower()}@trade" for s in symbols)
    return f"{base}?streams={streams}"


def parse_trade(raw: str | bytes) -> Tick | None:
    """Parse one combined-stream frame. Returns None for anything that is not a valid trade."""
    try:
        frame = json.loads(raw)
        data = frame.get("data", frame)
        if data.get("e") != "trade":
            return None
        price = float(data["p"])
        quantity = float(data["q"])
        if price <= 0 or quantity <= 0:
            return None
        return Tick(
            time=datetime.fromtimestamp(int(data["T"]) / 1000, tz=UTC),
            symbol=str(data["s"]).upper(),
            trade_id=int(data["t"]),
            price=price,
            quantity=quantity,
            is_buyer_maker=bool(data["m"]),
        )
    except (ValueError, KeyError, TypeError, json.JSONDecodeError):
        return None


def backoff_delays(base: float = 1.0, cap: float = 30.0, rng: random.Random | None = None):  # type: ignore[no-untyped-def]
    """Exponential backoff with full jitter: yields the next sleep, forever."""
    rng = rng or random.Random()
    attempt = 0
    while True:
        yield rng.uniform(0, min(cap, base * 2**attempt))
        attempt += 1


async def run_binance(
    symbols: list[str],
    sink: Callable[[Tick], Awaitable[None]],
    url: str | None = None,
    stop: asyncio.Event | None = None,
) -> None:
    """Consume the public trade stream forever, reconnecting with backoff. A duplicate replay after
    a reconnect is harmless: the database drops rows with a known (symbol, trade_id)."""
    target = url or stream_url(symbols)
    delays = backoff_delays()
    while not (stop and stop.is_set()):
        try:
            async with websockets.connect(target, ping_interval=20, max_queue=1024) as ws:
                log.info("binance connected: %s", ",".join(symbols))
                delays = backoff_delays()
                async for message in ws:
                    tick = parse_trade(message)
                    if tick is not None:
                        await sink(tick)
                    if stop and stop.is_set():
                        return
        except (websockets.WebSocketException, OSError) as error:
            delay = next(delays)
            log.warning("binance stream lost (%s); reconnecting in %.1fs", error, delay)
            await asyncio.sleep(delay)
