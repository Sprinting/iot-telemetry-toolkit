from __future__ import annotations

import json
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

import httpx
import paho.mqtt.client as mqtt
from fastapi.testclient import TestClient

from ingestion.clock import ManualClock
from ingestion.inputs.mqtt import MqttTelemetrySubscriber
from ingestion.main import create_app
from ingestion.processor import IngestionProcessor
from replay.assertions.evaluator import ReplayReport, evaluate_assertions
from replay.fixtures import FixtureEntry
from telemetry_core.config.models import AssertionSpec
from telemetry_core.contracts.outcomes import AlertEvent, IngestionOutcome


def _ensure_utc(moment: datetime) -> datetime:
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


class _LoopbackMqttClient:
    def __init__(self) -> None:
        self.on_connect: Any = None
        self.on_message: Any = None

    def subscribe(self, _topic: str, qos: int = 0) -> None:
        return None


class ReplayRunner:
    def __init__(
        self,
        config_root: Path,
        policy_id: str | None = None,
        fleet_id: str | None = None,
        target_url: str | None = None,
        mqtt_host: str | None = None,
        mqtt_port: int = 1883,
    ) -> None:
        self._config_root = config_root
        self._policy_id = policy_id
        self._fleet_id = fleet_id
        self._target_url = target_url.rstrip("/") if target_url else None
        self._mqtt_host = mqtt_host
        self._mqtt_port = mqtt_port

    def run(
        self,
        entries: list[FixtureEntry],
        assertion: AssertionSpec,
        transport: Literal["http", "mqtt"] = "http",
    ) -> ReplayReport:
        origin = _ensure_utc(assertion.origin_utc) if assertion.origin_utc else datetime(2026, 1, 1, tzinfo=timezone.utc)
        policy_id = self._policy_id or assertion.policy_id

        if self._target_url is not None and transport == "http":
            outcomes, alerts = self._run_remote_http(entries, assertion, origin)
        elif self._mqtt_host is not None and transport == "mqtt":
            if self._target_url is None:
                raise ValueError("target_url is required when mqtt_host is set")
            outcomes, alerts = self._run_remote_mqtt(entries, assertion, origin)
        else:
            outcomes, alerts = self._run_isolated(entries, assertion, policy_id, transport, origin)

        return evaluate_assertions(
            spec=assertion,
            outcomes=outcomes,
            alerts=alerts,
            transport=transport,
            origin_utc=origin,
        )

    def _run_isolated(
        self,
        entries: list[FixtureEntry],
        assertion: AssertionSpec,
        policy_id: str,
        transport: Literal["http", "mqtt"],
        origin: datetime,
    ) -> tuple[list[IngestionOutcome], list[AlertEvent]]:
        clock = ManualClock(origin)
        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "replay.db"
            processor = IngestionProcessor.from_catalog(
                config_root=self._config_root,
                policy_id=policy_id,
                db_path=db_path,
                fleet_id=self._fleet_id,
            )
            try:
                if transport == "http":
                    app = create_app(
                        processor=processor,
                        staleness_interval_seconds=0.0,
                        clock=clock,
                        enable_test_clock=True,
                    )
                    with TestClient(app) as client:
                        for entry in entries:
                            clock.set(origin + timedelta(seconds=entry.offset_seconds))
                            params = {"source_id": entry.source_id} if entry.source_id else None
                            resp = client.post("/v1/telemetry", json=entry.payload, params=params)
                            resp.raise_for_status()
                        if assertion.finalize_offset_seconds is not None:
                            target = origin + timedelta(seconds=assertion.finalize_offset_seconds)
                            resp = client.post(
                                "/v1/admin/clock",
                                json={"now": target.isoformat(), "run_staleness_check": True},
                            )
                            resp.raise_for_status()
                else:
                    subscriber = MqttTelemetrySubscriber(
                        processor=processor,
                        client=_LoopbackMqttClient(),
                        clock=clock,
                    )
                    for entry in entries:
                        clock.set(origin + timedelta(seconds=entry.offset_seconds))
                        topic = entry.topic or "telemetry/replay/default"
                        raw = entry.payload if isinstance(entry.payload, str) else json.dumps(entry.payload)
                        subscriber.handle_message(topic=topic, payload=raw, retain=entry.retain)
                    if assertion.finalize_offset_seconds is not None:
                        target = origin + timedelta(seconds=assertion.finalize_offset_seconds)
                        clock.set(target)
                        processor.check_staleness(now=target)

                return processor.get_outcomes(limit=5000), processor.get_alerts(limit=5000)
            finally:
                processor.close()

    def _run_remote_http(
        self,
        entries: list[FixtureEntry],
        assertion: AssertionSpec,
        origin: datetime,
    ) -> tuple[list[IngestionOutcome], list[AlertEvent]]:
        assert self._target_url is not None
        with httpx.Client(base_url=self._target_url, timeout=10.0) as client:
            for entry in entries:
                target = origin + timedelta(seconds=entry.offset_seconds)
                clock_resp = client.post(
                    "/v1/admin/clock",
                    json={"now": target.isoformat(), "run_staleness_check": False},
                )
                clock_resp.raise_for_status()
                params = {"source_id": entry.source_id} if entry.source_id else None
                resp = client.post("/v1/telemetry", json=entry.payload, params=params)
                resp.raise_for_status()
            if assertion.finalize_offset_seconds is not None:
                target = origin + timedelta(seconds=assertion.finalize_offset_seconds)
                resp = client.post(
                    "/v1/admin/clock",
                    json={"now": target.isoformat(), "run_staleness_check": True},
                )
                resp.raise_for_status()
            outcomes = [
                IngestionOutcome.model_validate(item)
                for item in client.get("/v1/readings", params={"limit": 5000}).json()
            ]
            alerts = [
                AlertEvent.model_validate(item)
                for item in client.get("/v1/alerts", params={"limit": 5000}).json()
            ]
            return outcomes, alerts

    def _run_remote_mqtt(
        self,
        entries: list[FixtureEntry],
        assertion: AssertionSpec,
        origin: datetime,
    ) -> tuple[list[IngestionOutcome], list[AlertEvent]]:
        assert self._target_url is not None
        assert self._mqtt_host is not None
        mqtt_client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
        mqtt_client.connect(self._mqtt_host, self._mqtt_port, keepalive=60)
        mqtt_client.loop_start()
        try:
            with httpx.Client(base_url=self._target_url, timeout=10.0) as http_client:
                for entry in entries:
                    target = origin + timedelta(seconds=entry.offset_seconds)
                    clock_resp = http_client.post(
                        "/v1/admin/clock",
                        json={"now": target.isoformat(), "run_staleness_check": False},
                    )
                    clock_resp.raise_for_status()
                    topic = entry.topic or "telemetry/replay/default"
                    raw = entry.payload if isinstance(entry.payload, str) else json.dumps(entry.payload)
                    info = mqtt_client.publish(topic, payload=raw, qos=1, retain=entry.retain)
                    info.wait_for_publish(timeout=5.0)
                if assertion.finalize_offset_seconds is not None:
                    target = origin + timedelta(seconds=assertion.finalize_offset_seconds)
                    finalize_resp = http_client.post(
                        "/v1/admin/clock",
                        json={"now": target.isoformat(), "run_staleness_check": True},
                    )
                    finalize_resp.raise_for_status()
                outcomes = self._poll_remote_outcomes(http_client, expected_min=len(entries))
                alerts = [
                    AlertEvent.model_validate(item)
                    for item in http_client.get("/v1/alerts", params={"limit": 5000}).json()
                ]
                return outcomes, alerts
        finally:
            mqtt_client.loop_stop()
            mqtt_client.disconnect()

    def _poll_remote_outcomes(
        self,
        http_client: httpx.Client,
        expected_min: int,
        timeout_seconds: float = 3.0,
        poll_interval: float = 0.05,
    ) -> list[IngestionOutcome]:
        deadline = time.monotonic() + timeout_seconds
        outcomes: list[IngestionOutcome] = []
        while True:
            resp = http_client.get("/v1/readings", params={"limit": 5000})
            resp.raise_for_status()
            outcomes = [IngestionOutcome.model_validate(item) for item in resp.json()]
            if len(outcomes) >= expected_min or time.monotonic() >= deadline:
                return outcomes
            time.sleep(poll_interval)
