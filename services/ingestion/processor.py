from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ingestion.storage.sqlite import SqliteTelemetryStore
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import DeviceProfile, PolicySpec, SourceMappingSpec, UnitRegistryConfig
from telemetry_core.contracts.outcomes import AlertEvent, ChannelLiveness, IngestionOutcome
from telemetry_core.mapping.mapper import PayloadMapper
from telemetry_core.pipeline.processor import TelemetryValidator
from telemetry_core.pipeline.units import CompiledUnitConverter
from telemetry_core.rules.evaluator import RulesEvaluator


@dataclass(frozen=True)
class ProcessResult:
    outcomes: list[IngestionOutcome] = field(default_factory=list)
    alerts: list[AlertEvent] = field(default_factory=list)


class IngestionProcessor:
    def __init__(
        self,
        catalog: ConfigCatalog,
        policy: PolicySpec,
        store: SqliteTelemetryStore | None = None,
        unit_registry: UnitRegistryConfig | None = None,
        device_profiles: dict[str, str] | None = None,
    ) -> None:
        self._catalog = catalog
        self._policy = policy
        self._store = store or SqliteTelemetryStore(":memory:")
        self._lock = threading.Lock()
        self._mapper = PayloadMapper()

        self._profiles: dict[str, DeviceProfile] = {
            profile_id: catalog.get_profile(profile_id)
            for profile_id in catalog.list_profiles()
        }
        resolved_units = unit_registry
        if resolved_units is None and policy.unit_registry_id is not None:
            try:
                resolved_units = catalog.get_unit_registry(policy.unit_registry_id)
            except FileNotFoundError:
                resolved_units = None

        self._sources: dict[str, SourceMappingSpec] = {
            source_id: catalog.get_source(source_id)
            for source_id in catalog.list_sources()
        }
        unit_converter = CompiledUnitConverter(resolved_units)
        unit_converter.validate_profiles(self._profiles)
        self._validator = TelemetryValidator(
            profiles=self._profiles,
            policy=policy,
            unit_converter=unit_converter,
            device_profiles=device_profiles,
        )
        liveness_states, stale_alerts = self._store.load_liveness_states()
        breach_states = self._store.load_breach_states()
        self._rules = RulesEvaluator(
            policy=policy,
            breach_states=breach_states,
            liveness_states=liveness_states,
            stale_alert_ids=stale_alerts,
        )

    @classmethod
    def from_catalog(
        cls,
        config_root: Path,
        policy_id: str,
        db_path: str | Path = ":memory:",
        fleet_id: str | None = None,
    ) -> IngestionProcessor:
        catalog = ConfigCatalog(config_root=config_root)
        policy = catalog.get_policy(policy_id)
        device_profiles: dict[str, str] = {}
        if fleet_id is not None:
            fleet = catalog.get_fleet(fleet_id)
            for member in fleet.members:
                for dev_id in member.resolve_device_ids():
                    device_profiles[dev_id] = member.profile_id
        return cls(
            catalog=catalog,
            policy=policy,
            store=SqliteTelemetryStore(db_path),
            device_profiles=device_profiles,
        )

    @property
    def store(self) -> SqliteTelemetryStore:
        return self._store

    @property
    def profiles(self) -> dict[str, DeviceProfile]:
        return dict(self._profiles)

    @property
    def sources(self) -> dict[str, SourceMappingSpec]:
        return dict(self._sources)

    def process_with_alerts(
        self,
        raw_payload: Any,
        source_id: str | None = None,
        received_at: datetime | None = None,
        retained: bool = False,
    ) -> ProcessResult:
        rx_time = received_at or datetime.now(timezone.utc)
        source = self._sources.get(source_id) if source_id is not None else None
        if source_id is not None and source is None:
            outcome = IngestionOutcome(
                source_id=source_id,
                status="rejected",
                received_at=rx_time if rx_time.tzinfo else rx_time.replace(tzinfo=timezone.utc),
                retained=retained,
                rejection_reason=f"unknown source_id '{source_id}'",
            )
            with self._lock:
                self._store.record_outcome(outcome)
            return ProcessResult(outcomes=[outcome], alerts=[])

        mapped_events = self._mapper.map_payload(raw_payload, source=source)
        outcomes: list[IngestionOutcome] = []
        triggered_alerts: list[AlertEvent] = []

        with self._lock:
            for raw_event in mapped_events:
                raw_event_id = raw_event.get("event_id")
                existing_fp = (
                    self._store.get_fingerprint(raw_event_id)
                    if isinstance(raw_event_id, str) and raw_event_id
                    else None
                )
                outcome = self._validator.validate(
                    raw_event=raw_event,
                    received_at=rx_time,
                    retained=retained,
                    existing_fingerprint=existing_fp,
                    source_id=source_id,
                )
                self._store.record_outcome(outcome)
                liveness, alerts = self._rules.evaluate_outcome(outcome)
                if liveness is not None:
                    key = (liveness.device_id, liveness.channel)
                    self._store.upsert_liveness(liveness, self._rules.stale_alert_ids.get(key))
                for alert in alerts:
                    self._store.record_alert(alert)
                    triggered_alerts.append(alert)
                if self._rules.breach_states:
                    self._store.save_breach_states(self._rules.breach_states)
                outcomes.append(outcome)

        return ProcessResult(outcomes=outcomes, alerts=triggered_alerts)

    def process(
        self,
        raw_payload: Any,
        source_id: str | None = None,
        received_at: datetime | None = None,
        retained: bool = False,
    ) -> list[IngestionOutcome]:
        return self.process_with_alerts(
            raw_payload=raw_payload,
            source_id=source_id,
            received_at=received_at,
            retained=retained,
        ).outcomes

    def check_staleness(self, now: datetime | None = None) -> list[AlertEvent]:
        check_time = now or datetime.now(timezone.utc)
        with self._lock:
            updated_liveness, alerts = self._rules.check_staleness(check_time)
            for liveness in updated_liveness:
                key = (liveness.device_id, liveness.channel)
                self._store.upsert_liveness(liveness, self._rules.stale_alert_ids.get(key))
            for alert in alerts:
                self._store.record_alert(alert)
            return alerts

    def get_outcomes(
        self,
        device_id: str | None = None,
        channel: str | None = None,
        status: str | None = None,
        limit: int = 500,
        newest_first: bool = False,
    ) -> list[IngestionOutcome]:
        return self._store.query_outcomes(
            device_id=device_id,
            channel=channel,
            status=status,
            limit=limit,
            newest_first=newest_first,
        )

    def get_liveness(self, device_id: str | None = None) -> list[ChannelLiveness]:
        return self._store.query_liveness(device_id=device_id)

    def get_alerts(
        self,
        device_id: str | None = None,
        channel: str | None = None,
        limit: int = 500,
        newest_first: bool = False,
    ) -> list[AlertEvent]:
        return self._store.query_alerts(
            device_id=device_id,
            channel=channel,
            limit=limit,
            newest_first=newest_first,
        )

    def close(self) -> None:
        self._store.close()
