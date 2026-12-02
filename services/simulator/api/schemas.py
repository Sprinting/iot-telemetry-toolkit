from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, model_validator

RunStatus = Literal["running", "completed", "stopped", "failed"]


class SinkConfig(BaseModel):
    kind: Literal["memory", "http", "mqtt"] = "memory"
    endpoint_url: str | None = None
    timeout_seconds: float = Field(default=5.0, gt=0.0)
    headers: dict[str, str] = Field(default_factory=dict)
    max_retries: int = Field(default=0, ge=0)
    broker_host: str | None = None
    broker_port: int = Field(default=1883, ge=1, le=65535)
    topic_template: str = Field(default="telemetry/{device_id}/{channel}", min_length=1)
    qos: Literal[0, 1, 2] = 1
    retain: bool = False
    username: str | None = None
    password: str | None = None

    @model_validator(mode="after")
    def validate_sink(self) -> SinkConfig:
        if self.kind == "http" and not self.endpoint_url:
            raise ValueError("endpoint_url is required when sink kind is http")
        if self.kind == "mqtt" and not self.broker_host:
            raise ValueError("broker_host is required when sink kind is mqtt")
        return self


class StartRunRequest(BaseModel):
    fleet_id: str = Field(min_length=1)
    scenario_id: str = Field(min_length=1)
    run_id: str | None = Field(default=None, min_length=1)
    seed: int | None = None
    time_scale: float | None = Field(default=None, gt=0.0)
    origin_utc: datetime | None = None
    sink: SinkConfig = Field(default_factory=SinkConfig)


class RunSnapshot(BaseModel):
    run_id: str
    fleet_id: str
    scenario_id: str
    status: RunStatus
    sink_kind: str
    emitted_count: int
    started_at_utc: datetime
    finished_at_utc: datetime | None = None
    error: str | None = None


class CatalogResponse(BaseModel):
    profiles: list[str]
    fleets: list[str]
    scenarios: list[str]
