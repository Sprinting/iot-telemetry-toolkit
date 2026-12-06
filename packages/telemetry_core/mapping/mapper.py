from __future__ import annotations

import hashlib
from typing import Any

from telemetry_core.config.models import SourceMappingSpec

_MISSING = object()


def _extract_path(payload: dict[str, Any], dotted_path: str) -> Any:
    current: Any = payload
    for part in dotted_path.split("."):
        if not isinstance(current, dict) or part not in current:
            return _MISSING
        current = current[part]
    return current


def _derive_event_id(
    source_id: str,
    base_event_id: Any,
    device_id: Any,
    channel: str,
    timestamp: Any,
    multi_channel: bool,
) -> str:
    if isinstance(base_event_id, str) and base_event_id:
        return f"{base_event_id}:{channel}" if multi_channel else base_event_id
    raw = f"{source_id}:{device_id}:{channel}:{timestamp}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


class PayloadMapper:
    def map_payload(
        self,
        raw_payload: Any,
        source: SourceMappingSpec | None = None,
    ) -> list[dict[str, Any]]:
        if not isinstance(raw_payload, dict):
            return [{"_raw_error": "payload must be a JSON object"}]

        if source is None:
            return [dict(raw_payload)]

        device_id = _extract_path(raw_payload, source.device_id_path)
        timestamp = _extract_path(raw_payload, source.timestamp_path)
        base_event_id = (
            _extract_path(raw_payload, source.event_id_path)
            if source.event_id_path is not None
            else _MISSING
        )

        metadata: dict[str, Any] = {"source_id": source.source_id}
        if source.profile_id is not None:
            metadata["profile_id"] = source.profile_id
        for target_key, source_path in source.metadata_paths.items():
            extracted = _extract_path(raw_payload, source_path)
            if extracted is not _MISSING:
                metadata[target_key] = extracted

        multi_channel = len(source.channels) > 1
        events: list[dict[str, Any]] = []
        for ch_spec in source.channels:
            value = _extract_path(raw_payload, ch_spec.value_path)
            if value is _MISSING:
                continue
            unit: Any = ch_spec.unit
            if ch_spec.unit_path is not None:
                extracted_unit = _extract_path(raw_payload, ch_spec.unit_path)
                if extracted_unit is not _MISSING:
                    unit = extracted_unit

            event: dict[str, Any] = {
                "event_id": _derive_event_id(
                    source_id=source.source_id,
                    base_event_id=None if base_event_id is _MISSING else base_event_id,
                    device_id=None if device_id is _MISSING else device_id,
                    channel=ch_spec.channel,
                    timestamp=None if timestamp is _MISSING else timestamp,
                    multi_channel=multi_channel,
                ),
                "device_id": None if device_id is _MISSING else device_id,
                "channel": ch_spec.channel,
                "value": value,
                "timestamp": None if timestamp is _MISSING else timestamp,
                "unit": unit,
                "metadata": dict(metadata),
            }
            events.append(event)

        if not events:
            return [
                {
                    "_raw_error": f"no mapped channel readings found for source '{source.source_id}'",
                    "device_id": None if device_id is _MISSING else device_id,
                }
            ]
        return events
