from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field, model_validator

from telemetry_core.config.models import ChannelValueType
from telemetry_core.contracts.outcomes import AlertEvent, ChannelLiveness, IngestionOutcome


class IngestResponse(BaseModel):
    accepted: int
    duplicates: int
    conflicts: int
    rejected: int
    outcomes: list[IngestionOutcome]
    alerts: list[AlertEvent] = Field(default_factory=list)


class DeviceStatusResponse(BaseModel):
    device_id: str
    channels: list[ChannelLiveness]


class ChannelMetadata(BaseModel):
    name: str
    value_type: ChannelValueType
    unit: str | None = None
    valid_min: float | None = None
    valid_max: float | None = None
    allowed_values: list[str] | None = None


class ProfileMetadataResponse(BaseModel):
    profile_id: str
    version: str
    channels: list[ChannelMetadata]


class ClockUpdateRequest(BaseModel):
    now: datetime | None = None
    advance_seconds: float | None = Field(default=None, ge=0.0)
    run_staleness_check: bool = True

    @model_validator(mode="after")
    def validate_clock_update(self) -> ClockUpdateRequest:
        if self.now is not None and self.advance_seconds is not None:
            raise ValueError("provide either now or advance_seconds, not both")
        return self


class ClockUpdateResponse(BaseModel):
    now: datetime
    alerts: list[AlertEvent] = Field(default_factory=list)
