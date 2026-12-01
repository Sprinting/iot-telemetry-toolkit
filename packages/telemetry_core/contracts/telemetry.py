from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator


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
    channel: str
    value: Any
    timestamp: datetime
    unit: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("timestamp")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @field_serializer("timestamp")
    def serialize_timestamp(self, value: datetime | Any) -> Any:
        if isinstance(value, datetime):
            return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        return value


class ScheduledEmission(BaseModel):
    model_config = ConfigDict(frozen=True)

    emit_at_seconds: float
    device_id: str
    channel: str
    sequence: int
    payload: dict[str, Any]
