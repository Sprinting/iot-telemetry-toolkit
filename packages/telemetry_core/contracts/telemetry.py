from __future__ import annotations

import hashlib
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


def deterministic_event_id(
    run_id: str,
    device_id: str,
    channel: str,
    sequence: int,
) -> str:
    raw = f"{run_id}:{device_id}:{channel}:{sequence}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


class TickContext(BaseModel):
    model_config = ConfigDict(frozen=True)

    run_id: str
    device_id: str
    profile_id: str
    channel: str
    elapsed_seconds: float
    sequence: int
    previous_value: Any = None
    precision: int | None = 4
    metadata: dict[str, Any] = Field(default_factory=dict)


class TelemetryReading(BaseModel):
    event_id: str
    device_id: str
    profile_id: str
    channel: str
    value: Any
    unit: str
    timestamp: str
    sequence: int
    metadata: dict[str, Any] = Field(default_factory=dict)


class ScheduledEmission(BaseModel):
    model_config = ConfigDict(frozen=True)

    emit_at_seconds: float
    device_id: str
    channel: str
    sequence: int
    payload: dict[str, Any]
