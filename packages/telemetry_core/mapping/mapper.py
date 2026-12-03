from __future__ import annotations

import hashlib
from typing import Any

from telemetry_core.config.models import SourceMappingSpec


class PayloadMapper:
    def _lookup(self, payload: dict[str, Any], path: str) -> tuple[bool, Any]:
        parts = path.split(".")
        node: Any = payload
        for segment in parts:
            if isinstance(node, dict) and segment in node:
                node = node[segment]
            else:
                return False, None
        return True, node

    def _build_metadata(self, payload: dict[str, Any], source: SourceMappingSpec) -> dict[str, Any]:
        result: dict[str, Any] = {"source_id": source.source_id}
        if source.profile_id:
            result["profile_id"] = source.profile_id
        for dest_key, dotted in source.metadata_paths.items():
            found, val = self._lookup(payload, dotted)
            if found:
                result[dest_key] = val
        return result

    def _build_event_id(
        self,
        source: SourceMappingSpec,
        base_id: Any,
        device_id: Any,
        channel: str,
        timestamp: Any,
    ) -> str:
        if isinstance(base_id, str) and len(base_id) > 0:
            if len(source.channels) > 1:
                return f"{base_id}:{channel}"
            return base_id
        seed = f"{source.source_id}:{device_id}:{channel}:{timestamp}"
        return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:24]

    def map_payload(
        self,
        raw_payload: Any,
        source: SourceMappingSpec | None = None,
    ) -> list[dict[str, Any]]:
        if not isinstance(raw_payload, dict):
            return [{"_raw_error": "payload must be a JSON object"}]
        if source is None:
            return [dict(raw_payload)]

        has_dev, dev_val = self._lookup(raw_payload, source.device_id_path)
        has_ts, ts_val = self._lookup(raw_payload, source.timestamp_path)
        base_id: Any = None
        if source.event_id_path is not None:
            has_id, id_val = self._lookup(raw_payload, source.event_id_path)
            if has_id:
                base_id = id_val

        shared_meta = self._build_metadata(raw_payload, source)
        expanded: list[dict[str, Any]] = []

        for channel_cfg in source.channels:
            found_val, reading_val = self._lookup(raw_payload, channel_cfg.value_path)
            if not found_val:
                continue
            unit_val = channel_cfg.unit
            if channel_cfg.unit_path is not None:
                found_u, extracted_u = self._lookup(raw_payload, channel_cfg.unit_path)
                if found_u:
                    unit_val = extracted_u
            record: dict[str, Any] = {
                "event_id": self._build_event_id(
                    source,
                    base_id,
                    dev_val if has_dev else None,
                    channel_cfg.channel,
                    ts_val if has_ts else None,
                ),
                "device_id": dev_val if has_dev else None,
                "channel": channel_cfg.channel,
                "value": reading_val,
                "timestamp": ts_val if has_ts else None,
                "unit": unit_val,
                "metadata": dict(shared_meta),
            }
            expanded.append(record)

        if len(expanded) == 0:
            return [
                {
                    "_raw_error": f"no mapped channel readings found for source '{source.source_id}'",
                    "device_id": dev_val if has_dev else None,
                }
            ]
        return expanded
