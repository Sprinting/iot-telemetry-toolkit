from __future__ import annotations

import threading

from telemetry_core.contracts.outcomes import AlertEvent, ChannelLiveness, IngestionOutcome


class InMemoryTelemetryStore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._outcomes: list[IngestionOutcome] = []
        self._fingerprints: dict[str, str] = {}
        self._liveness: dict[tuple[str, str], ChannelLiveness] = {}
        self._alerts: list[AlertEvent] = []

    def get_fingerprint(self, event_id: str) -> str | None:
        with self._lock:
            return self._fingerprints.get(event_id)

    def record_outcome(self, outcome: IngestionOutcome) -> None:
        with self._lock:
            self._outcomes.append(outcome)
            if outcome.status == "accepted" and outcome.event_id and outcome.fingerprint:
                self._fingerprints.setdefault(outcome.event_id, outcome.fingerprint)

    def upsert_liveness(self, liveness: ChannelLiveness) -> None:
        with self._lock:
            self._liveness[(liveness.device_id, liveness.channel)] = liveness

    def record_alert(self, alert: AlertEvent) -> None:
        with self._lock:
            self._alerts.append(alert)

    def query_outcomes(
        self,
        device_id: str | None = None,
        channel: str | None = None,
        status: str | None = None,
        limit: int = 500,
    ) -> list[IngestionOutcome]:
        with self._lock:
            items = list(self._outcomes)
        if device_id is not None:
            items = [i for i in items if i.device_id == device_id]
        if channel is not None:
            items = [i for i in items if i.channel == channel]
        if status is not None:
            items = [i for i in items if i.status == status]
        return items[:limit]

    def query_liveness(self, device_id: str | None = None) -> list[ChannelLiveness]:
        with self._lock:
            items = list(self._liveness.values())
        if device_id is not None:
            items = [i for i in items if i.device_id == device_id]
        return sorted(items, key=lambda x: (x.device_id, x.channel))

    def query_alerts(
        self,
        device_id: str | None = None,
        channel: str | None = None,
        limit: int = 500,
    ) -> list[AlertEvent]:
        with self._lock:
            items = list(self._alerts)
        if device_id is not None:
            items = [i for i in items if i.device_id == device_id]
        if channel is not None:
            items = [i for i in items if i.channel == channel]
        return items[:limit]

    def close(self) -> None:
        return None
