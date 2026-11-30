"""Coordinator settings from config/coordinator.yaml and the API key override."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Union

import yaml
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "coordinator.yaml"


class Settings(BaseModel):
    # Timing settings come from the YAML file (or a test).
    # Typos and unknown keys fail at startup.
    model_config = ConfigDict(extra="forbid", frozen=True)

    # Local demo key matches the Harness. Set COORDINATOR_API_KEY for other deployments.
    api_key: SecretStr = Field(default=SecretStr("test-key"), min_length=1)
    heartbeat_timeout_seconds: float = Field(gt=0)
    monitor_interval_seconds: float = Field(gt=0)
    # Add this line so the scheduler knows how long to sleep
    scheduler_interval_seconds: float = Field(gt=0)

    # Lease deadlines and retry limits from the team's timing parameter table.
    offer_timeout_seconds: float = Field(gt=0)
    lease_duration_seconds: float = Field(gt=0)
    max_lease_remaining_seconds: float = Field(gt=0)
    max_attempts: int = Field(ge=1)
    offer_timeouts_before_exclude: int = Field(ge=1)
    queue_timeout_seconds: float = Field(gt=0)

    @field_validator("lease_duration_seconds", "max_lease_remaining_seconds")
    @classmethod
    def validate_lease_duration(cls, seconds: float) -> float:
        try:
            _ = datetime.now(timezone.utc) + timedelta(seconds=seconds)
        except OverflowError as exc:
            raise ValueError("lease deadline is outside the supported datetime range") from exc
        return seconds


def load_settings(path: Union[str, Path] = DEFAULT_CONFIG_PATH) -> Settings:
    """Read the settings YAML file and apply the API key environment override."""
    with open(path, encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if "COORDINATOR_API_KEY" in os.environ:
        data["api_key"] = os.environ["COORDINATOR_API_KEY"]
    return Settings(**data)
