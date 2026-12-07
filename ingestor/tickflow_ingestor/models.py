from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, TypeAlias

from asyncpg import Connection
from asyncpg.pool import PoolConnectionProxy

# Either a plain connection or one checked out of a pool.
Conn: TypeAlias = "Connection[Any] | PoolConnectionProxy[Any]"


@dataclass(frozen=True, slots=True)
class Tick:
    time: datetime  # timezone-aware, UTC
    symbol: str
    trade_id: int
    price: float
    quantity: float
    is_buyer_maker: bool

    def as_record(self) -> tuple[datetime, str, int, float, float, bool]:
        return (
            self.time,
            self.symbol,
            self.trade_id,
            self.price,
            self.quantity,
            self.is_buyer_maker,
        )


@dataclass(frozen=True, slots=True)
class FxRate:
    rate_date: date
    currency: str
    unit: int
    forex_buying: Decimal | None
    forex_selling: Decimal | None
    banknote_buying: Decimal | None
    banknote_selling: Decimal | None
