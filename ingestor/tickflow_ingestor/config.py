from __future__ import annotations

from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed, validated environment. The process fails fast on a bad value."""

    model_config = SettingsConfigDict(env_prefix="", extra="ignore")

    database_url: str = "postgresql://tickflow:tickflow@localhost:5432/tickflow"
    source: Literal["simulated", "binance"] = "simulated"
    symbols: list[str] = Field(
        default_factory=lambda: ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"]
    )
    # simulator
    sim_ticks_per_second: float = Field(default=200.0, gt=0, le=200_000)
    sim_seed: int = 42
    # buffering / batching
    queue_capacity: int = Field(default=50_000, ge=100)
    overflow_policy: Literal["drop_oldest", "block"] = "drop_oldest"
    batch_max: int = Field(default=5_000, ge=1)
    flush_interval_ms: int = Field(default=250, ge=10)
    write_retries: int = Field(default=5, ge=0)
    # fx
    fx_poll_seconds: int = Field(default=3_600, ge=60)
    fx_enabled: bool = True
    tcmb_url: str = "https://www.tcmb.gov.tr/kurlar/today.xml"
    # status
    status_interval_seconds: float = Field(default=5.0, gt=0)
    instance_name: str = "ingestor-1"

    @field_validator("symbols", mode="before")
    @classmethod
    def _split_symbols(cls, value: object) -> object:
        if isinstance(value, str):
            return [s.strip().upper() for s in value.split(",") if s.strip()]
        return value
