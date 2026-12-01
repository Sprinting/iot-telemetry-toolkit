from __future__ import annotations

from typing import Any, Protocol

from telemetry_core.contracts.telemetry import TelemetryReading


class PayloadEncoder(Protocol):
    def encode(self, reading: TelemetryReading) -> dict[str, Any]: ...


class CanonicalPayloadEncoder:
    def encode(self, reading: TelemetryReading) -> dict[str, Any]:
        return reading.model_dump(mode="json")
