from __future__ import annotations

import threading
from datetime import datetime, timezone
from typing import Any

from ingestion.storage.memory import InMemoryTelemetryStore
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import PolicySpec
from telemetry_core.contracts.outcomes import AlertEvent, ChannelLiveness, IngestionOutcome
from telemetry_core.mapping.mapper import PayloadMapper
from telemetry_core.pipeline.processor import TelemetryValidator
from telemetry_core.pipeline.units import CompiledUnitConverter
from telemetry_core.rules.evaluator import RulesEvaluator


class IngestionProcessor:
    def __init__(
        self,
        catalog: ConfigCatalog,
        policy: PolicySpec,
        store: InMemoryTelemetryStore | None = None,
        device_profiles: dict[str, str] | None = None,
    ) -> None:
        self._catalog = catalog
        self._policy = policy
        self._store = store or InMemoryTelemetryStore()
        self._lock = threading.Lock()
        self._mapper = PayloadMapper()
        profiles = {pid: catalog.get_profile(pid) for pid in catalog.list_profiles()}
        self._sources = {sid: catalog.get_source(sid) for sid in catalog.list_sources()}
        units = catalog.get_unit_registry(policy.unit_registry_id) if policy.unit_registry_id else None
        self._validator = TelemetryValidator(
            profiles=profiles,
            policy=policy,
            unit_converter=CompiledUnitConverter(units),
            device_profiles=device_profiles,
        )
        self._rules = RulesEvaluator(policy=policy)

    @property
    def store(self) -> InMemoryTelemetryStore:
        return self._store

    def process(
        self,
        raw_payload: Any,
        source_id: str | None = None,
        received_at: datetime | None = None,
        retained: bool = False,
    ) -> list[IngestionOutcome]:
        rx_time = received_at or datetime.now(timezone.utc)
        source = self._sources.get(source_id) if source_id is not None else None
        mapped = self._mapper.map_payload(raw_payload, source=source)
        outcomes: list[IngestionOutcome] = []
        with self._lock:
            for item in mapped:
                eid = item.get("event_id")
                existing = self._store.get_fingerprint(eid) if isinstance(eid, str) and eid else None
                outcome = self._validator.validate(
                    raw_event=item,
                    received_at=rx_time,
                    retained=retained,
                    existing_fingerprint=existing,
                )
                self._store.record_outcome(outcome)
                liveness, alerts = self._rules.evaluate_outcome(outcome)
                if liveness is not None:
                    self._store.upsert_liveness(liveness)
                for alert in alerts:
                    self._store.record_alert(alert)
                outcomes.append(outcome)
        return outcomes

    def get_liveness(self, device_id: str | None = None) -> list[ChannelLiveness]:
        return self._store.query_liveness(device_id=device_id)

    def get_alerts(self, device_id: str | None = None, channel: str | None = None) -> list[AlertEvent]:
        return self._store.query_alerts(device_id=device_id, channel=channel)

    def close(self) -> None:
        self._store.close()
