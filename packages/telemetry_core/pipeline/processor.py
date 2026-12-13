from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime, timezone
from typing import Any

from pydantic import ValidationError

from telemetry_core.config.models import ChannelSpec, DeviceProfile, PolicySpec
from telemetry_core.contracts.outcomes import IngestionOutcome, QualityFlag
from telemetry_core.contracts.telemetry import TelemetryReading
from telemetry_core.pipeline.units import CompiledUnitConverter, UnitConversionError


def _is_numeric(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def payload_fingerprint(reading: TelemetryReading) -> str:
    canonical = json.dumps(
        {
            "device_id": reading.device_id,
            "channel": reading.channel,
            "value": reading.value,
            "unit": reading.unit,
            "timestamp": reading.timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "metadata": reading.metadata,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class TelemetryValidator:
    def __init__(
        self,
        profiles: dict[str, DeviceProfile],
        policy: PolicySpec,
        unit_converter: CompiledUnitConverter | None = None,
        device_profiles: dict[str, str] | None = None,
    ) -> None:
        self._profiles = dict(profiles)
        self._policy = policy
        self._unit_converter = unit_converter or CompiledUnitConverter()
        self._device_profiles = dict(device_profiles or {})

    def _resolve_channel(self, reading: TelemetryReading) -> tuple[DeviceProfile | None, ChannelSpec | None]:
        profile_id = reading.metadata.get("profile_id") or self._device_profiles.get(reading.device_id)
        if isinstance(profile_id, str) and profile_id in self._profiles:
            profile = self._profiles[profile_id]
            for ch in profile.channels:
                if ch.name == reading.channel:
                    return profile, ch
            return profile, None
        matches: list[tuple[DeviceProfile, ChannelSpec]] = []
        for profile in self._profiles.values():
            for ch in profile.channels:
                if ch.name == reading.channel:
                    matches.append((profile, ch))
        if len(matches) == 1:
            return matches[0]
        return None, None

    def validate(
        self,
        raw_event: dict[str, Any],
        received_at: datetime,
        retained: bool = False,
        existing_fingerprint: str | None = None,
        source_id: str | None = None,
    ) -> IngestionOutcome:
        rx_utc = (
            received_at.replace(tzinfo=timezone.utc)
            if received_at.tzinfo is None
            else received_at.astimezone(timezone.utc)
        )
        if "_raw_error" in raw_event:
            return IngestionOutcome(
                source_id=source_id,
                device_id=raw_event.get("device_id"),
                status="rejected",
                received_at=rx_utc,
                retained=retained,
                rejection_reason=str(raw_event["_raw_error"]),
            )

        try:
            reading = TelemetryReading.model_validate(raw_event)
        except ValidationError as exc:
            first = exc.errors()[0]
            loc = ".".join(str(part) for part in first.get("loc", ()))
            reason = f"invalid {loc}: {first.get('msg', 'validation failed')}" if loc else str(exc)
            return IngestionOutcome(
                source_id=source_id,
                event_id=raw_event.get("event_id") if isinstance(raw_event.get("event_id"), str) else None,
                device_id=raw_event.get("device_id") if isinstance(raw_event.get("device_id"), str) else None,
                channel=raw_event.get("channel") if isinstance(raw_event.get("channel"), str) else None,
                status="rejected",
                original_value=raw_event.get("value"),
                original_unit=raw_event.get("unit") if isinstance(raw_event.get("unit"), str) else None,
                received_at=rx_utc,
                retained=retained,
                rejection_reason=reason,
            )

        if not reading.event_id or not reading.device_id or not reading.channel:
            return IngestionOutcome(
                source_id=source_id,
                event_id=reading.event_id or None,
                device_id=reading.device_id or None,
                channel=reading.channel or None,
                status="rejected",
                original_value=reading.value,
                original_unit=reading.unit,
                event_timestamp=reading.timestamp,
                received_at=rx_utc,
                retained=retained,
                rejection_reason="event_id, device_id, and channel must be non-empty",
                metadata=dict(reading.metadata),
            )

        fingerprint = payload_fingerprint(reading)
        if existing_fingerprint is not None:
            if existing_fingerprint == fingerprint:
                return IngestionOutcome(
                source_id=source_id,
                    event_id=reading.event_id,
                    device_id=reading.device_id,
                    channel=reading.channel,
                    status="duplicate",
                    original_value=reading.value,
                    original_unit=reading.unit,
                    event_timestamp=reading.timestamp,
                    received_at=rx_utc,
                    retained=retained,
                    fingerprint=fingerprint,
                    metadata=dict(reading.metadata),
                )
            return IngestionOutcome(
                source_id=source_id,
                event_id=reading.event_id,
                device_id=reading.device_id,
                channel=reading.channel,
                status="conflict",
                original_value=reading.value,
                original_unit=reading.unit,
                event_timestamp=reading.timestamp,
                received_at=rx_utc,
                retained=retained,
                rejection_reason=f"event_id '{reading.event_id}' reused with conflicting payload",
                fingerprint=fingerprint,
                metadata=dict(reading.metadata),
            )

        skew_seconds = (reading.timestamp - rx_utc).total_seconds()
        if skew_seconds > self._policy.max_future_skew_seconds:
            return IngestionOutcome(
                source_id=source_id,
                event_id=reading.event_id,
                device_id=reading.device_id,
                channel=reading.channel,
                status="rejected",
                original_value=reading.value,
                original_unit=reading.unit,
                event_timestamp=reading.timestamp,
                received_at=rx_utc,
                retained=retained,
                rejection_reason="timestamp exceeds max_future_skew_seconds",
                fingerprint=fingerprint,
                metadata=dict(reading.metadata),
            )

        profile, channel_spec = self._resolve_channel(reading)
        if channel_spec is None:
            detail = (
                f"unknown channel '{reading.channel}' for profile '{profile.profile_id}'"
                if profile is not None
                else f"unknown device/channel '{reading.device_id}/{reading.channel}'"
            )
            return IngestionOutcome(
                source_id=source_id,
                event_id=reading.event_id,
                device_id=reading.device_id,
                channel=reading.channel,
                status="rejected",
                original_value=reading.value,
                original_unit=reading.unit,
                event_timestamp=reading.timestamp,
                received_at=rx_utc,
                retained=retained,
                rejection_reason=detail,
                fingerprint=fingerprint,
                metadata=dict(reading.metadata),
            )

        quality_flags: list[QualityFlag] = []
        normalized_value: Any = reading.value
        normalized_unit: str | None = reading.unit

        if channel_spec.value_type == "numeric":
            if not _is_numeric(reading.value):
                return IngestionOutcome(
                source_id=source_id,
                    event_id=reading.event_id,
                    device_id=reading.device_id,
                    channel=reading.channel,
                    status="rejected",
                    original_value=reading.value,
                    original_unit=reading.unit,
                    event_timestamp=reading.timestamp,
                    received_at=rx_utc,
                    retained=retained,
                    rejection_reason=f"expected numeric value for channel '{reading.channel}'",
                    fingerprint=fingerprint,
                    metadata=dict(reading.metadata),
                )
            try:
                converted, target_unit, did_convert = self._unit_converter.convert(
                    float(reading.value),
                    reading.unit,
                    channel_spec.unit,
                )
            except UnitConversionError as exc:
                return IngestionOutcome(
                source_id=source_id,
                    event_id=reading.event_id,
                    device_id=reading.device_id,
                    channel=reading.channel,
                    status="rejected",
                    original_value=reading.value,
                    original_unit=reading.unit,
                    event_timestamp=reading.timestamp,
                    received_at=rx_utc,
                    retained=retained,
                    rejection_reason=str(exc),
                    fingerprint=fingerprint,
                    metadata=dict(reading.metadata),
                )
            if channel_spec.precision is not None:
                converted = round(converted, channel_spec.precision)
            normalized_value = converted
            normalized_unit = target_unit
            if did_convert:
                quality_flags.append("unit_converted")
            out_low = channel_spec.valid_min is not None and normalized_value < channel_spec.valid_min
            out_high = channel_spec.valid_max is not None and normalized_value > channel_spec.valid_max
            if out_low or out_high:
                if self._policy.reject_out_of_range:
                    return IngestionOutcome(
                source_id=source_id,
                        event_id=reading.event_id,
                        device_id=reading.device_id,
                        channel=reading.channel,
                        status="rejected",
                        original_value=reading.value,
                        original_unit=reading.unit,
                        normalized_value=normalized_value,
                        normalized_unit=normalized_unit,
                        event_timestamp=reading.timestamp,
                        received_at=rx_utc,
                        retained=retained,
                        quality_flags=["out_of_range"],
                        rejection_reason=f"value {normalized_value} out of valid range",
                        fingerprint=fingerprint,
                        metadata=dict(reading.metadata),
                    )
                quality_flags.append("out_of_range")

        elif channel_spec.value_type == "boolean":
            if not isinstance(reading.value, bool):
                return IngestionOutcome(
                source_id=source_id,
                    event_id=reading.event_id,
                    device_id=reading.device_id,
                    channel=reading.channel,
                    status="rejected",
                    original_value=reading.value,
                    original_unit=reading.unit,
                    event_timestamp=reading.timestamp,
                    received_at=rx_utc,
                    retained=retained,
                    rejection_reason=f"expected boolean value for channel '{reading.channel}'",
                    fingerprint=fingerprint,
                    metadata=dict(reading.metadata),
                )
            normalized_unit = channel_spec.unit

        else:
            if not isinstance(reading.value, str) or reading.value not in (channel_spec.allowed_values or []):
                return IngestionOutcome(
                source_id=source_id,
                    event_id=reading.event_id,
                    device_id=reading.device_id,
                    channel=reading.channel,
                    status="rejected",
                    original_value=reading.value,
                    original_unit=reading.unit,
                    event_timestamp=reading.timestamp,
                    received_at=rx_utc,
                    retained=retained,
                    rejection_reason=f"invalid enum value '{reading.value}' for channel '{reading.channel}'",
                    fingerprint=fingerprint,
                    metadata=dict(reading.metadata),
                )
            normalized_unit = channel_spec.unit

        lag_seconds = (rx_utc - reading.timestamp).total_seconds()
        if lag_seconds > self._policy.late_arrival_threshold_seconds:
            quality_flags.append("late")

        if "out_of_range" not in quality_flags:
            quality_flags.insert(0, "valid")

        return IngestionOutcome(
            source_id=source_id,
            event_id=reading.event_id,
            device_id=reading.device_id,
            channel=reading.channel,
            status="accepted",
            original_value=reading.value,
            original_unit=reading.unit,
            normalized_value=normalized_value,
            normalized_unit=normalized_unit,
            event_timestamp=reading.timestamp,
            received_at=rx_utc,
            retained=retained,
            quality_flags=quality_flags,
            fingerprint=fingerprint,
            metadata=dict(reading.metadata),
        )
