from __future__ import annotations

import asyncio

import pytest

from tests.conftest import make_tick
from tickflow_ingestor.buffer import TickBuffer


async def test_drop_oldest_keeps_newest_and_counts_drops() -> None:
    buf = TickBuffer(3, "drop_oldest")
    for i in range(1, 6):
        await buf.put(make_tick(i))
    batch = await buf.drain(10, 0.01)
    assert [t.trade_id for t in batch] == [3, 4, 5]
    assert buf.dropped == 2
    assert buf.accepted == 5


async def test_block_policy_waits_for_room_and_loses_nothing() -> None:
    buf = TickBuffer(2, "block")
    await buf.put(make_tick(1))
    await buf.put(make_tick(2))
    producer = asyncio.create_task(buf.put(make_tick(3)))
    await asyncio.sleep(0.05)
    assert not producer.done()  # backpressure: the producer is held
    assert [t.trade_id for t in await buf.drain(1, 0.01)] == [1]
    await asyncio.wait_for(producer, 1)
    assert [t.trade_id for t in await buf.drain(10, 0.01)] == [2, 3]
    assert buf.dropped == 0


async def test_drain_returns_empty_after_timeout() -> None:
    assert await TickBuffer(4).drain(10, 0.02) == []


async def test_drain_wakes_up_as_soon_as_data_arrives() -> None:
    buf = TickBuffer(10)
    waiter = asyncio.create_task(buf.drain(10, 5.0))
    await asyncio.sleep(0.02)
    await buf.put(make_tick(1))
    batch = await asyncio.wait_for(waiter, 1)
    assert len(batch) == 1


async def test_drain_respects_max_items() -> None:
    buf = TickBuffer(10)
    for i in range(1, 8):
        await buf.put(make_tick(i))
    assert len(await buf.drain(5, 0.01)) == 5
    assert len(buf) == 2


async def test_requeue_front_restores_order_and_respects_capacity() -> None:
    buf = TickBuffer(4)
    await buf.put(make_tick(10))
    buf.requeue_front([make_tick(1), make_tick(2), make_tick(3), make_tick(4)])
    assert [t.trade_id for t in await buf.drain(10, 0.01)] == [2, 3, 4, 10]
    assert buf.dropped == 1


def test_capacity_must_be_positive() -> None:
    with pytest.raises(ValueError):
        TickBuffer(0)
