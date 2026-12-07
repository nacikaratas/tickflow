from __future__ import annotations

import json
import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from tests.conftest import make_tick
from tickflow_ingestor.binance import backoff_delays, parse_trade, stream_url
from tickflow_ingestor.migrations import MIGRATIONS_DIR, up_sql
from tickflow_ingestor.simulator import PriceModel, generate_history
from tickflow_ingestor.tcmb import parse_tcmb
from tickflow_ingestor.writer import batch_summary

TRADE: dict[str, Any] = {
    "stream": "btcusdt@trade",
    "data": {
        "e": "trade",
        "E": 1,
        "s": "BTCUSDT",
        "t": 12345,
        "p": "97000.10",
        "q": "0.005",
        "T": 1_765_000_000_123,
        "m": True,
    },
}


def test_parse_trade_maps_fields() -> None:
    tick = parse_trade(json.dumps(TRADE))
    assert tick is not None
    assert (tick.symbol, tick.trade_id, tick.price, tick.quantity) == (
        "BTCUSDT",
        12345,
        97000.10,
        0.005,
    )
    assert tick.is_buyer_maker is True
    assert tick.time == datetime.fromtimestamp(1_765_000_000.123, tz=UTC)


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        "{}",
        json.dumps({"data": {"e": "kline"}}),
        json.dumps({"data": {**TRADE["data"], "p": "0"}}),
        json.dumps({"data": {**TRADE["data"], "q": "-1"}}),
        json.dumps({"data": {**TRADE["data"], "p": "abc"}}),
    ],
)
def test_parse_trade_rejects_garbage_without_raising(raw: str) -> None:
    assert parse_trade(raw) is None


def test_stream_url_lists_lowercase_trade_streams() -> None:
    url = stream_url(["BTCUSDT", "ETHUSDT"], "wss://x/stream")
    assert url == "wss://x/stream?streams=btcusdt@trade/ethusdt@trade"


def test_backoff_grows_then_caps_with_jitter() -> None:
    delays = backoff_delays(base=1.0, cap=8.0, rng=random.Random(1))
    values = [next(delays) for _ in range(12)]
    assert all(0 <= v <= 8.0 for v in values)
    assert max(values) > 1.0


def test_simulator_is_deterministic_and_strictly_increasing() -> None:
    start = datetime(2030, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=5)
    a = list(generate_history(["BTCUSDT", "ETHUSDT"], start, end, 2.0, seed=7))
    b = list(generate_history(["BTCUSDT", "ETHUSDT"], start, end, 2.0, seed=7))
    assert a == b
    assert len(a) == 2 * 2 * 300
    for symbol in ("BTCUSDT", "ETHUSDT"):
        times = [t.time for t in a if t.symbol == symbol]
        assert times == sorted(set(times))
        assert all(t.price > 0 and t.quantity > 0 for t in a)


def test_simulator_can_resume_from_a_known_price() -> None:
    model = PriceModel(["BTCUSDT"], 1, {"BTCUSDT": 50_000.0}, {"BTCUSDT": 9_000})
    tick = model.next_tick("BTCUSDT", datetime(2030, 1, 1, tzinfo=UTC), 1.0)
    assert abs(tick.price / 50_000.0 - 1) < 0.01
    assert tick.trade_id == 9_001


TCMB_XML = """<?xml version="1.0" encoding="UTF-8"?>
<Tarih_Date Tarih="05.12.2026" Date="12/05/2026" Bulten_No="2026/200">
  <Currency CrossOrder="0" Kod="USD" CurrencyCode="USD"><Unit>1</Unit>
    <ForexBuying>42.1000</ForexBuying><ForexSelling>42.1800</ForexSelling>
    <BanknoteBuying>42.0700</BanknoteBuying><BanknoteSelling>42.2400</BanknoteSelling></Currency>
  <Currency CrossOrder="9" Kod="JPY" CurrencyCode="JPY"><Unit>100</Unit>
    <ForexBuying>27.0000</ForexBuying><ForexSelling>27.1000</ForexSelling>
    <BanknoteBuying/><BanknoteSelling/></Currency>
  <Currency CrossOrder="" Kod="XDR" CurrencyCode="XDR"><Unit>1</Unit>
    <ForexBuying/><ForexSelling/><BanknoteBuying/><BanknoteSelling/></Currency>
</Tarih_Date>"""


def test_parse_tcmb_extracts_rates_and_skips_unusable_rows() -> None:
    rates = parse_tcmb(TCMB_XML)
    assert [r.currency for r in rates] == ["USD", "JPY"]
    usd = rates[0]
    assert usd.rate_date.isoformat() == "2026-12-05"
    assert usd.forex_selling == Decimal("42.1800")
    jpy = rates[1]
    assert jpy.unit == 100 and jpy.banknote_buying is None


def test_parse_tcmb_rejects_documents_without_a_date() -> None:
    with pytest.raises(ValueError):
        parse_tcmb("<Tarih_Date></Tarih_Date>")


def test_batch_summary_has_last_price_and_count_per_symbol() -> None:
    batch = [make_tick(1, price=10), make_tick(2, price=11), make_tick(3, "ETHUSDT", 5)]
    summary = json.loads(batch_summary(batch))
    assert summary["BTCUSDT"]["p"] == 11 and summary["BTCUSDT"]["n"] == 2
    assert summary["ETHUSDT"]["n"] == 1
    assert len(batch_summary(batch)) < 8000


def test_up_sql_strips_the_down_half() -> None:
    files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    assert files, "migrations must exist"
    for file in files:
        sql = up_sql(file)
        assert "DROP TABLE ticks" not in sql
        assert "Down Migration" not in sql
