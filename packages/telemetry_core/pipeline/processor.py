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


def payload_fingerprint(reading: TelemetryReading) -> str:
    body = json.dumps(
        {
            "device_id": reading.device_id,
            "channel": reading.channel,
            "value": reading.value,
            "unit": reading.unit,
            "timestamp": reading.timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        },
        sort_keys=True,
    )
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


class TelemetryValidator:
    def __init__(
        self,
        profiles: dict[str, DeviceProfile],
        policy: PolicySpec,
        device_profiles: dict[str, str] | None = None,
    ) -> None:
        self._profiles = dict(profiles)
        self._policy = policy
        self._device_profiles = dict(device_profiles or {})
        self._conversions = {
            (rule.from_unit, rule.to_unit): (rule.scale, rule.offset)
            for rule in policy.unit_conversions
        }

    def _find_channel(self, reading: TelemetryReading) -> ChannelSpec | None:
        pid = reading.metadata.get("profile_id") or self._device_profiles.get(reading.device_id)
        if isinstance(pid, str) and pid in self._profiles:
            for ch in self._profiles[pid].channels:
                if ch.name == reading.channel:
                    return ch
            return None
        for profile in self._profiles.values():
            for ch in profile.channels:
                if ch.name == reading.channel:
                    return ch
        return None

    def validate(
        self,
        raw_event: dict[str, Any],
        received_at: datetime,
        retained: bool = False,
        existing_fingerprint: str | None = None,
    ) -> IngestionOutcome:
        rx = received_at.replace(tzinfo=timezone.utc) if received_at.tzinfo is None else received_at.astimezone(timezone.utc)
        if "_raw_error" in raw_event:
            return IngestionOutcome(
                device_id=raw_event.get("device_id"),
                status="rejected",
                received_at=rx,
                retained=retained,
                rejection_reason=str(raw_event["_raw_error"]),
            )
        try:
            reading = TelemetryReading.model_validate(raw_event)
        except ValidationError as exc:
            return IngestionOutcome(
                status="rejected",
                received_at=rx,
                retained=retained,
                rejection_reason=str(exc),
            )

        fp = payload_fingerprint(reading)
        if existing_fingerprint is not None:
            if existing_fingerprint == fp:
                return IngestionOutcome(
                    event_id=reading.event_id,
                    device_id=reading.device_id,
                    channel=reading.channel,
                    status="duplicate",
                    value=reading.value,
                    unit=reading.unit,
                    event_timestamp=reading.timestamp,
                    received_at=rx,
                    retained=retained,
                    fingerprint=fp,
                )
            return IngestionOutcome(
                event_id=reading.event_id,
                device_id=reading.device_id,
                channel=reading.channel,
                status="conflict",
                value=reading.value,
                unit=reading.unit,
                event_timestamp=reading.timestamp,
                received_at=rx,
                retained=retained,
                rejection_reason="conflicting payload for event_id",
                fingerprint=fp,
            )

        ch = self._find_channel(reading)
        if ch is None:
            return IngestionOutcome(
                event_id=reading.event_id,
                device_id=reading.device_id,
                channel=reading.channel,
                status="rejected",
                value=reading.value,
                unit=reading.unit,
                event_timestamp=reading.timestamp,
                received_at=rx,
                retained=retained,
                rejection_reason=f"unknown channel '{reading.channel}'",
                fingerprint=fp,
            )

        flags: list[QualityFlag] = []
        val: Any = reading.value
        unit: str | None = reading.unit

        if ch.value_type == "numeric":
            if not isinstance(val, (int, float)) or isinstance(val, bool) or not math.isfinite(float(val)):
                return IngestionOutcome(
                    event_id=reading.event_id,
                    device_id=reading.device_id,
                    channel=reading.channel,
                    status="rejected",
                    value=reading.value,
                    unit=reading.unit,
                    event_timestamp=reading.timestamp,
                    received_at=rx,
                    retained=retained,
                    rejection_reason="expected numeric value",
                    fingerprint=fp,
                )
            if ch.unit is not None and unit is not None and unit != ch.unit:
                pair = self._conversions.get((unit, ch.unit))
                if pair is None:
                    return IngestionOutcome(
                        event_id=reading.event_id,
                        device_id=reading.device_id,
                        channel=reading.channel,
                        status="rejected",
                        value=reading.value,
                        unit=reading.unit,
                        event_timestamp=reading.timestamp,
                        received_at=rx,
                        retained=retained,
                        rejection_reason=f"unsupported unit '{unit}'",
                        fingerprint=fp,
                    )
                val = (float(val) * pair[0]) + pair[1]
                unit = ch.unit
                flags.append("unit_converted")
            if ch.precision is not None:
                val = round(float(val), ch.precision)
        elif ch.value_type == "boolean" and not isinstance(val, bool):
            return IngestionOutcome(
                event_id=reading.event_id,
                device_id=reading.device_id,
                channel=reading.channel,
                status="rejected",
                value=reading.value,
                event_timestamp=reading.timestamp,
                received_at=rx,
                retained=retained,
                rejection_reason="expected boolean value",
                fingerprint=fp,
            )

        flags.insert(0, "valid")
        return IngestionOutcome(
            event_id=reading.event_id,
            device_id=reading.device_id,
            channel=reading.channel,
            status="accepted",
            value=val,
            unit=unit,
            event_timestamp=reading.timestamp,
            received_at=rx,
            retained=retained,
            quality_flags=flags,
            fingerprint=fp,
            metadata=dict(reading.metadata),
        )
