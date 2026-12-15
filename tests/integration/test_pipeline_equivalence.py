from __future__ import annotations

import json
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from ingestion.clock import ManualClock
from ingestion.inputs.mqtt import MqttTelemetrySubscriber
from ingestion.main import create_app
from ingestion.processor import IngestionProcessor
from replay.fixtures import FixtureEntry
from replay.runner import ReplayRunner
from simulator.engine.simulator import SimulationEngine
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import AssertionSpec, ExpectedCounts

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_ROOT = REPO_ROOT / "config"


class _FakeMqttClient:
    def __init__(self) -> None:
        self.on_connect: Any = None
        self.on_message: Any = None

    def subscribe(self, _topic: str, qos: int = 0) -> None:
        return None


class TestPipelineEquivalence(unittest.TestCase):
    def test_mixed_fleet_equivalent_across_http_mqtt_and_replay(self) -> None:
        catalog = ConfigCatalog(config_root=CONFIG_ROOT)
        engine = SimulationEngine(catalog=catalog)
        emissions = list(
            engine.stream_by_id(
                fleet_id="mixed_warehouse",
                scenario_id="cold_storage_excursion",
                run_id="equiv-run",
            )
        )[:15]
        self.assertGreater(len(emissions), 0)
        channels_seen = {em.channel for em in emissions}
        self.assertTrue({"temperature", "humidity", "door_open", "compressor_mode"}.issubset(channels_seen))

        origin = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

        http_clock = ManualClock(origin)
        http_proc = IngestionProcessor.from_catalog(
            config_root=CONFIG_ROOT,
            policy_id="cold_storage_policy",
            db_path=":memory:",
            fleet_id="mixed_warehouse",
        )
        mqtt_clock = ManualClock(origin)
        mqtt_proc = IngestionProcessor.from_catalog(
            config_root=CONFIG_ROOT,
            policy_id="cold_storage_policy",
            db_path=":memory:",
            fleet_id="mixed_warehouse",
        )
        try:
            app = create_app(
                processor=http_proc,
                staleness_interval_seconds=0.0,
                clock=http_clock,
                enable_test_clock=True,
            )
            subscriber = MqttTelemetrySubscriber(
                processor=mqtt_proc,
                client=_FakeMqttClient(),
                clock=mqtt_clock,
            )
            with TestClient(app) as client:
                for em in emissions:
                    ts = origin.replace(second=0)
                    http_clock.set(ts)
                    mqtt_clock.set(ts)
                    resp = client.post("/v1/telemetry", json=em.payload)
                    self.assertEqual(resp.status_code, 202)
                    subscriber.handle_message(
                        topic=f"telemetry/{em.device_id}/{em.channel}",
                        payload=json.dumps(em.payload),
                        retain=False,
                    )

            http_rows = [
                (o.event_id, o.device_id, o.channel, o.status, o.normalized_value, o.quality_flags)
                for o in http_proc.get_outcomes(limit=500)
            ]
            mqtt_rows = [
                (o.event_id, o.device_id, o.channel, o.status, o.normalized_value, o.quality_flags)
                for o in mqtt_proc.get_outcomes(limit=500)
            ]
            self.assertEqual(http_rows, mqtt_rows)

            entries = [FixtureEntry(offset_seconds=0.0, payload=em.payload) for em in emissions]
            assertion = AssertionSpec(
                version="1.0",
                assertion_id="equiv-check",
                origin_utc=origin,
                counts=ExpectedCounts(accepted=len(emissions), duplicates=0, rejected=0),
            )
            report = ReplayRunner(config_root=CONFIG_ROOT, fleet_id="mixed_warehouse").run(
                entries=entries,
                assertion=assertion,
                transport="http",
            )
            self.assertTrue(report.passed)
        finally:
            http_proc.close()
            mqtt_proc.close()
