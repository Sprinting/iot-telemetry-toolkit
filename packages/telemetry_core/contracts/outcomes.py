from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

IngestStatus = Literal["accepted", "duplicate", "conflict", "rejected"]
QualityFlag = Literal["valid", "out_of_range", "unit_converted", "late", "stale"]
AlertState = Literal["active", "recovered"]
AlertRuleKind = Literal["threshold", "staleness"]


class IngestionOutcome(BaseModel):
    event_id: str | None = None
    source_id: str | None = None
    device_id: str | None = None
    channel: str | None = None
    status: IngestStatus
    original_value: Any = None
    original_unit: str | None = None
    normalized_value: Any = None
    normalized_unit: str | None = None
    event_timestamp: datetime | None = None
    received_at: datetime
    retained: bool = False
    quality_flags: list[QualityFlag] = Field(default_factory=list)
    rejection_reason: str | None = None
    fingerprint: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class ChannelLiveness(BaseModel):
    device_id: str
    channel: str
    last_event_time: datetime | None = None
    last_receipt_time: datetime | None = None
    last_valid_reading_time: datetime | None = None
    is_stale: bool = False
    stale_since: datetime | None = None


class AlertEvent(BaseModel):
    alert_id: str
    rule_id: str
    rule_kind: AlertRuleKind
    device_id: str
    channel: str
    state: AlertState
    severity: str
    triggered_at: datetime
    resolved_at: datetime | None = None
    value: Any = None
    message: str
