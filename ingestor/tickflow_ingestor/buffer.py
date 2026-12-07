from __future__ import annotations

import asyncio
from collections import deque
from typing import Literal

from .models import Tick

OverflowPolicy = Literal["drop_oldest", "block"]


class TickBuffer:
    """A bounded hand-off between the sources (fast, bursty) and the writer (batching, slower).

    The capacity is the backpressure contract:
      * ``block``: ``put`` waits for room. For a WebSocket source that stops reading the socket, so
        TCP flow control pushes back on the exchange. Nothing is lost, latency grows instead.
      * ``drop_oldest``: ``put`` never waits, the oldest tick is discarded and counted. Memory is
        bounded and the system stays current, which is what a live chart wants.
    """

    def __init__(self, capacity: int, policy: OverflowPolicy = "drop_oldest") -> None:
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self._capacity = capacity
        self._policy: OverflowPolicy = policy
        self._items: deque[Tick] = deque()
        self._not_empty = asyncio.Event()
        self._not_full = asyncio.Event()
        self._not_full.set()
        self.dropped = 0
        self.accepted = 0

    def __len__(self) -> int:
        return len(self._items)

    @property
    def capacity(self) -> int:
        return self._capacity

    async def put(self, tick: Tick) -> None:
        if len(self._items) >= self._capacity:
            if self._policy == "drop_oldest":
                self._items.popleft()
                self.dropped += 1
            else:
                while len(self._items) >= self._capacity:
                    self._not_full.clear()
                    await self._not_full.wait()
        self._items.append(tick)
        self.accepted += 1
        self._not_empty.set()

    async def drain(self, max_items: int, wait: float) -> list[Tick]:
        """Up to ``max_items`` ticks; returns once any are queued, or [] after ``wait`` seconds."""
        if not self._items:
            self._not_empty.clear()
            try:
                await asyncio.wait_for(self._not_empty.wait(), wait)
            except TimeoutError:
                return []
        batch: list[Tick] = []
        while self._items and len(batch) < max_items:
            batch.append(self._items.popleft())
        if len(self._items) < self._capacity:
            self._not_full.set()
        return batch

    def requeue_front(self, batch: list[Tick]) -> None:
        """Put a failed batch back in order. Respects capacity by discarding the oldest overflow."""
        for tick in reversed(batch):
            if len(self._items) >= self._capacity:
                self.dropped += 1
                continue
            self._items.appendleft(tick)
        self._not_empty.set()
