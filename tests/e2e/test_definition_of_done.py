from __future__ import annotations

import shutil
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

from ingestion.clock import ManualClock
from ingestion.main import create_app
from replay.fixtures import load_fixture
from replay.runner import ReplayRunner
from simulator.engine.simulator import SimulationEngine
from telemetry_core.config.loader import ConfigCatalog

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_ROOT = REPO_ROOT / "config"
FIXTURES_ROOT = REPO_ROOT / "fixtures"


class TestDefinitionOfDone(unittest.TestCase):
    def test_repeatable_seeded_runs_produce_identical_outcomes_and_alerts(self) -> None:
        catalog = ConfigCatalog(config_root=CONFIG_ROOT)
        assertion = catalog.get_assertion("cold_storage_replay")
        entries = load_fixture(FIXTURES_ROOT / "sample_telemetry.json")

        report_a = ReplayRunner(config_root=CONFIG_ROOT).run(entries=entries, assertion=assertion, transport="http")
        report_b = ReplayRunner(config_root=CONFIG_ROOT).run(entries=entries, assertion=assertion, transport="http")
        self.assertTrue(report_a.passed)
        self.assertEqual(report_a.model_dump(), report_b.model_dump())

    def test_config_only_onboarding_of_new_sensor_profile(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_cfg = Path(tmp_dir) / "config"
            shutil.copytree(CONFIG_ROOT, tmp_cfg)

            (tmp_cfg / "profiles" / "power_meter.yaml").write_text(
                'version: "1.0"\n'
                "profile_id: power_meter\n"
                "channels:\n"
                "  - name: voltage\n"
                "    unit: V\n"
                "    sampling_interval_seconds: 5.0\n"
                "    valid_min: 0.0\n"
                "    valid_max: 500.0\n"
                "    signal:\n"
                "      kind: constant\n"
                "      params:\n"
                "        baseline: 230.0\n",
                encoding="utf-8",
            )
            (tmp_cfg / "fleets" / "power_fleet.yaml").write_text(
                'version: "1.0"\n'
                "fleet_id: power_fleet\n"
                "members:\n"
                "  - profile_id: power_meter\n"
                "    device_prefix: meter\n"
                "    count: 1\n",
                encoding="utf-8",
            )

            catalog = ConfigCatalog(config_root=tmp_cfg)
            emissions = list(
                SimulationEngine(catalog=catalog).stream_by_id(
                    fleet_id="power_fleet",
                    scenario_id="cold_storage_excursion",
                    run_id="onboard-1",
                )
            )[:2]
            self.assertEqual(len(emissions), 2)

            clock = ManualClock(datetime(2026, 1, 1, 0, 0, 1, tzinfo=timezone.utc))
            app = create_app(
                config_root=tmp_cfg,
                policy_id="cold_storage_policy",
                fleet_id="power_fleet",
                db_path=":memory:",
                staleness_interval_seconds=0.0,
                clock=clock,
            )
            with TestClient(app) as client:
                profiles = client.get("/v1/profiles").json()
                profile_map = {item["profile_id"]: item for item in profiles}
                self.assertIn("power_meter", profile_map)
                self.assertEqual(profile_map["power_meter"]["channels"][0]["name"], "voltage")
                self.assertEqual(profile_map["power_meter"]["channels"][0]["unit"], "V")

                resp = client.post("/v1/telemetry", json=emissions[0].payload)
                self.assertEqual(resp.status_code, 202)
                self.assertEqual(resp.json()["accepted"], 1)
                self.assertEqual(resp.json()["outcomes"][0]["normalized_value"], 230.0)
                self.assertEqual(resp.json()["outcomes"][0]["normalized_unit"], "V")

    def test_seeded_simulator_runs_produce_identical_flags_and_alerts(self) -> None:
        from datetime import datetime, timedelta, timezone
        from ingestion.processor import IngestionProcessor
        from simulator.engine.simulator import SimulationEngine

        catalog = ConfigCatalog(config_root=Path("config"))
        origin = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

        def run_once(db_path: Path) -> tuple[list[tuple[str | None, str | None, str, tuple[str, ...]]], list[tuple[str, str, str]]]:
            engine = SimulationEngine(catalog=catalog)
            processor = IngestionProcessor.from_catalog(
                config_root=Path("config"),
                policy_id="cold_storage_policy",
                db_path=db_path,
                fleet_id="cold_storage_pilot",
            )
            try:
                all_outcomes = []
                all_alerts = []
                for emitted in engine.stream_by_id(
                    fleet_id="cold_storage_pilot",
                    scenario_id="cold_storage_excursion",
                    run_id="e2e-seeded",
                    origin_utc=origin,
                ):
                    rx = origin + timedelta(seconds=emitted.emit_at_seconds)
                    res = processor.process_with_alerts(
                        raw_payload=emitted.payload,
                        received_at=rx,
                    )
                    all_outcomes.extend(res.outcomes)
                    all_alerts.extend(res.alerts)
                flags = [
                    (o.device_id, o.channel, o.status, tuple(o.quality_flags))
                    for o in all_outcomes
                ]
                alerts = [(a.rule_id, a.device_id, a.state) for a in all_alerts]
                return flags, alerts
            finally:
                processor.close()

        with tempfile.TemporaryDirectory() as tmp_dir:
            r1 = run_once(Path(tmp_dir) / "run1.db")
            r2 = run_once(Path(tmp_dir) / "run2.db")
            self.assertEqual(r1, r2)
            self.assertGreater(len(r1[0]), 0)
