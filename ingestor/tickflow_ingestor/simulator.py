from __future__ import annotations

import asyncio
import math
import random
from collections.abc import Awaitable, Callable, Iterator
from datetime import UTC, datetime, timedelta

from .models import Tick

# Starting prices close to the live Binance prices of 2026-12-07 (so a demo next to the real
# stream looks plausible) and an annualised volatility per symbol; unknown symbols get a default.
START_PRICES = {
    "BTCUSDT": 47_600.0,
    "ETHUSDT": 1_480.0,
    "SOLUSDT": 62.0,
    "BNBUSDT": 457.0,
    "XRPUSDT": 0.80,
}
VOLATILITY = {"BTCUSDT": 0.55, "ETHUSDT": 0.7, "SOLUSDT": 0.95, "BNBUSDT": 0.6, "XRPUSDT": 0.9}
SECONDS_PER_YEAR = 365 * 24 * 3600
PRICE_DECIMALS = 8


class PriceModel:
    """Geometric Brownian motion per symbol; deterministic for a given seed."""

    def __init__(
        self,
        symbols: list[str],
        seed: int,
        resume_prices: dict[str, float] | None = None,
        resume_ids: dict[str, int] | None = None,
    ) -> None:
        self._rng = random.Random(seed)
        resume_prices = resume_prices or {}
        resume_ids = resume_ids or {}
        self.prices = {s: resume_prices.get(s, START_PRICES.get(s, 100.0)) for s in symbols}
        self._next_id = {s: resume_ids.get(s, 1_000_000) for s in symbols}

    def next_tick(self, symbol: str, at: datetime, dt_seconds: float) -> Tick:
        sigma = VOLATILITY.get(symbol, 0.8)
        shock = self._rng.gauss(0.0, 1.0)
        drift = -0.5 * sigma**2 * dt_seconds / SECONDS_PER_YEAR
        diffusion = sigma * math.sqrt(dt_seconds / SECONDS_PER_YEAR) * shock
        price = max(self.prices[symbol] * math.exp(drift + diffusion), 1e-8)
        self.prices[symbol] = price
        self._next_id[symbol] += 1
        quantity = round(self._rng.lognormvariate(-2.0, 1.0), 6) or 0.000001
        return Tick(
            time=at,
            symbol=symbol,
            trade_id=self._next_id[symbol],
            price=round(price, PRICE_DECIMALS),
            quantity=quantity,
            is_buyer_maker=shock < 0,
        )


def generate_history(
    symbols: list[str],
    start: datetime,
    end: datetime,
    ticks_per_second_per_symbol: float,
    seed: int,
) -> Iterator[Tick]:
    """Deterministic tick history, strictly increasing in time per symbol (unique microseconds),
    so candle open/close are well defined. Used by backfill and by the benchmark."""
    if ticks_per_second_per_symbol <= 0:
        raise ValueError("rate must be positive")
    model = PriceModel(symbols, seed)
    step = timedelta(seconds=1.0 / ticks_per_second_per_symbol)
    step_us = max(1, int(step.total_seconds() * 1_000_000))
    now = start
    while now < end:
        for offset, symbol in enumerate(symbols):
            yield model.next_tick(
                symbol, now + timedelta(microseconds=offset), step.total_seconds()
            )
        now += timedelta(microseconds=max(step_us, len(symbols) + 1))


async def run_simulator(
    symbols: list[str],
    sink: Callable[[Tick], Awaitable[None]],
    ticks_per_second: float,
    seed: int,
    stop: asyncio.Event | None = None,
    resume_prices: dict[str, float] | None = None,
    resume_ids: dict[str, int] | None = None,
) -> None:
    """Live synthetic feed at roughly ``ticks_per_second`` ticks in total, paced in 20 ms slices."""
    model = PriceModel(symbols, seed + 1, resume_prices, resume_ids)
    slice_seconds = 0.02
    per_slice = max(1, round(ticks_per_second * slice_seconds))
    last_us = 0
    while not (stop and stop.is_set()):
        started = asyncio.get_running_loop().time()
        for i in range(per_slice):
            now = datetime.now(UTC)
            us = int(now.timestamp() * 1_000_000)
            if us <= last_us:  # keep timestamps strictly increasing across the whole feed
                us = last_us + 1
                now = datetime.fromtimestamp(us / 1_000_000, tz=UTC)
            last_us = us
            symbol = symbols[i % len(symbols)]
            await sink(
                model.next_tick(symbol, now, 1.0 / max(ticks_per_second / len(symbols), 1e-9))
            )
        elapsed = asyncio.get_running_loop().time() - started
        await asyncio.sleep(max(0.0, slice_seconds - elapsed))
