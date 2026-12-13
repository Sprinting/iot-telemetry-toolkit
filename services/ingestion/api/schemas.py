from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from telemetry_core.contracts.outcomes import AlertEvent, DeviceLivenessRecord, IngestionOutcome


class IngestResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    accepted: int = Field(ge=0)
    outcomes: list[IngestionOutcome]


class HealthResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: str
    policy_id: str
    fleet_id: str | None = None
    devices_tracked: int = Field(ge=0)


class ReadingsResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    count: int = Field(ge=0)
    items: list[IngestionOutcome]


class DevicesResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    count: int = Field(ge=0)
    items: list[DeviceLivenessRecord]


class AlertsResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    count: int = Field(ge=0)
    items: list[AlertEvent]
