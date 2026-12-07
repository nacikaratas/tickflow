from __future__ import annotations

import logging
from datetime import datetime
from decimal import Decimal, InvalidOperation

import httpx
from defusedxml import ElementTree

from .models import FxRate

log = logging.getLogger(__name__)


def _decimal(text: str | None) -> Decimal | None:
    if text is None or not text.strip():
        return None
    try:
        value = Decimal(text.strip())
    except InvalidOperation:
        return None
    return value if value > 0 else None


def parse_tcmb(xml: str | bytes) -> list[FxRate]:
    """Parse TCMB ``today.xml``. Rows without a usable rate (e.g. blank IRR) are skipped."""
    root = ElementTree.fromstring(xml)
    raw_date = root.get("Date")
    if raw_date is None:
        raise ValueError("TCMB document has no Date attribute")
    rate_date = datetime.strptime(raw_date, "%m/%d/%Y").date()
    rates: list[FxRate] = []
    for node in root.findall("Currency"):
        code = node.get("CurrencyCode")
        if not code or len(code) != 3:
            continue
        unit = int((node.findtext("Unit") or "1").strip() or "1")
        rate = FxRate(
            rate_date=rate_date,
            currency=code,
            unit=unit,
            forex_buying=_decimal(node.findtext("ForexBuying")),
            forex_selling=_decimal(node.findtext("ForexSelling")),
            banknote_buying=_decimal(node.findtext("BanknoteBuying")),
            banknote_selling=_decimal(node.findtext("BanknoteSelling")),
        )
        if rate.forex_buying is None and rate.forex_selling is None:
            continue
        rates.append(rate)
    return rates


async def fetch_rates(url: str, client: httpx.AsyncClient | None = None) -> list[FxRate]:
    owns = client is None
    client = client or httpx.AsyncClient(timeout=15.0)
    try:
        response = await client.get(url)
        response.raise_for_status()
        return parse_tcmb(response.content)
    finally:
        if owns:
            await client.aclose()
