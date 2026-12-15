from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

ChannelValueType = Literal["numeric", "boolean", "enum"]
AlertSeverity = Literal["info", "warning", "critical"]


class SignalSpec(BaseModel):
    kind: str = Field(min_length=1)
    params: dict[str, Any] = Field(default_factory=dict)


class ChannelSpec(BaseModel):
    name: str = Field(min_length=1)
    value_type: ChannelValueType = "numeric"
    unit: str | None = Field(default=None, min_length=1)
    sampling_interval_seconds: float = Field(ge=0.001)
    valid_min: float | None = None
    valid_max: float | None = None
    precision: int | None = Field(default=None, ge=0)
    allowed_values: list[str] | None = None
    signal: SignalSpec

    @model_validator(mode="after")
    def validate_channel(self) -> ChannelSpec:
        if self.value_type == "numeric":
            if self.allowed_values is not None:
                raise ValueError("allowed_values is only valid for enum channels")
            if self.valid_min is not None and self.valid_max is not None and self.valid_min >= self.valid_max:
                raise ValueError("valid_min must be strictly less than valid_max")
            if "precision" not in self.model_fields_set:
                self.precision = 4
            return self

        if self.valid_min is not None or self.valid_max is not None:
            raise ValueError("valid_min and valid_max are only valid for numeric channels")
        if self.precision is not None:
            raise ValueError("precision is only valid for numeric channels")

        if self.value_type == "boolean":
            if self.allowed_values is not None:
                raise ValueError("allowed_values is only valid for enum channels")
            return self

        if not self.allowed_values:
            raise ValueError("allowed_values must be non-empty for enum channels")
        if any(not item for item in self.allowed_values):
            raise ValueError("allowed_values entries must be non-empty")
        if len(set(self.allowed_values)) != len(self.allowed_values):
            raise ValueError("allowed_values must be unique")
        return self


class DeviceProfile(BaseModel):
    version: str = Field(min_length=1)
    profile_id: str = Field(min_length=1)
    channels: list[ChannelSpec] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_unique_channels(self) -> DeviceProfile:
        names = [ch.name for ch in self.channels]
        if len(set(names)) != len(names):
            raise ValueError("channel names within a profile must be unique")
        return self


class FleetMemberSpec(BaseModel):
    profile_id: str = Field(min_length=1)
    device_prefix: str | None = Field(default=None, min_length=1)
    count: int | None = Field(default=None, ge=1)
    device_ids: list[str] | None = Field(default=None, min_length=1)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_device_identity(self) -> FleetMemberSpec:
        if self.device_ids is not None:
            if self.device_prefix is not None:
                raise ValueError("device_ids and device_prefix cannot both be set")
            if self.count is not None:
                raise ValueError("count cannot be set when device_ids is provided")
            if any(not dev_id for dev_id in self.device_ids):
                raise ValueError("device_ids entries must be non-empty")
            if len(set(self.device_ids)) != len(self.device_ids):
                raise ValueError("device_ids must be unique")
        else:
            if self.device_prefix is None:
                raise ValueError("either device_prefix or device_ids must be provided")
            if self.count is None:
                self.count = 1
        return self

    def resolve_device_ids(self) -> list[str]:
        if self.device_ids is not None:
            return list(self.device_ids)
        return [f"{self.device_prefix}-{index:02d}" for index in range(1, (self.count or 1) + 1)]


class FleetSpec(BaseModel):
    version: str = Field(min_length=1)
    fleet_id: str = Field(min_length=1)
    members: list[FleetMemberSpec] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_unique_devices(self) -> FleetSpec:
        seen: set[str] = set()
        for member in self.members:
            for dev_id in member.resolve_device_ids():
                if dev_id in seen:
                    raise ValueError(f"Duplicate device_id across fleet: {dev_id}")
                seen.add(dev_id)
        return self


class FaultSpec(BaseModel):
    kind: str = Field(min_length=1)
    start_offset_seconds: float = Field(ge=0.0)
    end_offset_seconds: float = Field(ge=0.0)
    channel: str | None = None
    device_id: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_window(self) -> FaultSpec:
        if self.end_offset_seconds < self.start_offset_seconds:
            raise ValueError("end_offset_seconds must be greater than or equal to start_offset_seconds")
        return self


class ScenarioSpec(BaseModel):
    version: str = Field(min_length=1)
    scenario_id: str = Field(min_length=1)
    seed: int = 42
    duration_seconds: float = Field(default=120.0, gt=0.0)
    time_scale: float = Field(default=1.0, gt=0.0)
    start_time_utc: datetime | None = None
    faults: list[FaultSpec] = Field(default_factory=list)


class UnitConversionRule(BaseModel):
    from_unit: str = Field(min_length=1)
    to_unit: str = Field(min_length=1)
    scale: float
    offset: float = 0.0


class UnitRegistryConfig(BaseModel):
    version: str = Field(min_length=1)
    canonical_units: list[str] = Field(default_factory=list)
    conversions: list[UnitConversionRule] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_units(self) -> UnitRegistryConfig:
        if any(not unit for unit in self.canonical_units):
            raise ValueError("canonical_units entries must be non-empty")
        if len(set(self.canonical_units)) != len(self.canonical_units):
            raise ValueError("canonical_units entries must be unique")
        if self.canonical_units:
            allowed = set(self.canonical_units)
            for rule in self.conversions:
                if rule.to_unit not in allowed:
                    raise ValueError(f"conversion target unit '{rule.to_unit}' is not in canonical_units")
        return self


class ChannelExtractionSpec(BaseModel):
    channel: str = Field(min_length=1)
    value_path: str = Field(min_length=1)
    unit: str | None = Field(default=None, min_length=1)
    unit_path: str | None = Field(default=None, min_length=1)


class SourceMappingSpec(BaseModel):
    version: str = Field(min_length=1)
    source_id: str = Field(min_length=1)
    transport: Literal["http", "mqtt", "replay"] = "http"
    mqtt_topic: str | None = Field(default=None, min_length=1)
    qos: Literal[0, 1, 2] = 1
    profile_id: str | None = Field(default=None, min_length=1)
    device_id_path: str = Field(min_length=1)
    timestamp_path: str = Field(min_length=1)
    event_id_path: str | None = Field(default=None, min_length=1)
    metadata_paths: dict[str, str] = Field(default_factory=dict)
    channels: list[ChannelExtractionSpec] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_unique_channels(self) -> SourceMappingSpec:
        names = [item.channel for item in self.channels]
        if len(set(names)) != len(names):
            raise ValueError("mapped channel names within a source must be unique")
        return self


class ThresholdRuleSpec(BaseModel):
    rule_id: str = Field(min_length=1)
    channel: str = Field(min_length=1)
    device_id: str | None = None
    min_value: float | None = None
    max_value: float | None = None
    equals_value: bool | str | None = None
    sustained_seconds: float = Field(default=0.0, ge=0.0)
    severity: AlertSeverity = "warning"

    @model_validator(mode="after")
    def validate_condition(self) -> ThresholdRuleSpec:
        has_bounds = self.min_value is not None or self.max_value is not None
        if not has_bounds and self.equals_value is None:
            raise ValueError("threshold rule must define min_value, max_value, or equals_value")
        if has_bounds and self.equals_value is not None:
            raise ValueError("equals_value cannot be combined with numeric bounds")
        if self.min_value is not None and self.max_value is not None and self.min_value >= self.max_value:
            raise ValueError("min_value must be strictly less than max_value")
        return self


class StalenessRuleSpec(BaseModel):
    channel: str = Field(min_length=1)
    device_id: str | None = None
    stale_after_seconds: float = Field(gt=0.0)
    severity: AlertSeverity = "warning"


class PolicySpec(BaseModel):
    version: str = Field(min_length=1)
    policy_id: str = Field(min_length=1)
    max_future_skew_seconds: float = Field(default=300.0, ge=0.0)
    late_arrival_threshold_seconds: float = Field(default=30.0, ge=0.0)
    reject_out_of_range: bool = False
    unit_registry_id: str | None = Field(default="units", min_length=1)
    thresholds: list[ThresholdRuleSpec] = Field(default_factory=list)
    staleness: list[StalenessRuleSpec] = Field(default_factory=list)


class ExpectedCounts(BaseModel):
    accepted: int | None = Field(default=None, ge=0)
    duplicates: int | None = Field(default=None, ge=0)
    conflicts: int | None = Field(default=None, ge=0)
    rejected: int | None = Field(default=None, ge=0)


class AlertTimingAssertion(BaseModel):
    rule_id: str = Field(min_length=1)
    rule_kind: Literal["threshold", "staleness"] | None = None
    device_id: str | None = None
    channel: str | None = None
    state: Literal["active", "recovered"] = "active"
    min_offset_seconds: float | None = Field(default=None, ge=0.0)
    max_offset_seconds: float | None = Field(default=None, ge=0.0)

    @model_validator(mode="after")
    def validate_timing_window(self) -> AlertTimingAssertion:
        if (
            self.min_offset_seconds is not None
            and self.max_offset_seconds is not None
            and self.min_offset_seconds > self.max_offset_seconds
        ):
            raise ValueError("min_offset_seconds must be less than or equal to max_offset_seconds")
        return self


class AssertionSpec(BaseModel):
    version: str = Field(min_length=1)
    assertion_id: str = Field(min_length=1)
    policy_id: str = Field(default="cold_storage_policy", min_length=1)
    origin_utc: datetime | None = None
    finalize_offset_seconds: float | None = Field(default=None, ge=0.0)
    counts: ExpectedCounts = Field(default_factory=ExpectedCounts)
    required_quality_flags: list[str] = Field(default_factory=list)
    required_rejection_reasons: list[str] = Field(default_factory=list)
    expected_alerts: list[AlertTimingAssertion] = Field(default_factory=list)
    allow_unexpected_alerts: bool = False
