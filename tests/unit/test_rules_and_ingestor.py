from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ingestion.processor import IngestionProcessor
from simulator.engine.simulator import SimulationEngine
from telemetry_core.config.loader import ConfigCatalog

CONFIG_ROOT = Path(__file__).resolve().parents[2] / "config"


class TestRulesAndIngestor(unittest.TestCase):
    def test_sustained_breach_recovery_and_restart_persistence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "telemetry.db"
            processor = IngestionProcessor.from_catalog(
                config_root=CONFIG_ROOT,
                policy_id="cold_storage_policy",
                db_path=db_path,
                fleet_id="cold_storage_pilot",
            )
            t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
            readings = [
                ("e1", 0, 9.0),
                ("e2", 10, 9.5),
                ("e3", 15, 9.8),
                ("e4", 20, 4.0),
            ]
            for eid, offset, val in readings:
                ts = t0 + timedelta(seconds=offset)
                outcomes = processor.process(
                    {
                        "event_id": eid,
                        "device_id": "cold-unit-01",
                        "channel": "temperature",
                        "value": val,
                        "unit": "degC",
                        "timestamp": ts.isoformat().replace("+00:00", "Z"),
                    },
                    received_at=ts + timedelta(seconds=1),
                )
                self.assertEqual(outcomes[0].status, "accepted")

            alerts = processor.get_alerts(device_id="cold-unit-01", channel="temperature")
            self.assertEqual([a.state for a in alerts], ["active", "recovered"])
            self.assertEqual(alerts[0].triggered_at, t0 + timedelta(seconds=15))
            self.assertEqual(alerts[1].resolved_at, t0 + timedelta(seconds=20))
            self.assertEqual(alerts[0].alert_id, alerts[1].alert_id)
            processor.close()

            restarted = IngestionProcessor.from_catalog(
                config_root=CONFIG_ROOT,
                policy_id="cold_storage_policy",
                db_path=db_path,
                fleet_id="cold_storage_pilot",
            )
            dup = restarted.process(
                {
                    "event_id": "e1",
                    "device_id": "cold-unit-01",
                    "channel": "temperature",
                    "value": 9.0,
                    "unit": "degC",
                    "timestamp": t0.isoformat().replace("+00:00", "Z"),
                },
                received_at=t0 + timedelta(seconds=30),
            )
            self.assertEqual(dup[0].status, "duplicate")
            restarted.close()

    def test_staleness_recovery_and_mqtt_retained_liveness_isolation(self) -> None:
        processor = IngestionProcessor.from_catalog(
            config_root=CONFIG_ROOT,
            policy_id="cold_storage_policy",
            fleet_id="cold_storage_pilot",
        )
        t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

        retained_out = processor.process(
            {
                "event_id": "ret-1",
                "device_id": "cold-unit-01",
                "channel": "temperature",
                "value": 4.0,
                "unit": "degC",
                "timestamp": t0.isoformat().replace("+00:00", "Z"),
            },
            received_at=t0,
            retained=True,
        )
        self.assertEqual(retained_out[0].status, "accepted")
        self.assertEqual(processor.get_liveness("cold-unit-01"), [])

        processor.process(
            {
                "event_id": "live-1",
                "device_id": "cold-unit-01",
                "channel": "temperature",
                "value": 4.2,
                "unit": "degC",
                "timestamp": (t0 + timedelta(seconds=5)).isoformat().replace("+00:00", "Z"),
            },
            received_at=t0 + timedelta(seconds=5),
            retained=False,
        )
        self.assertEqual(processor.check_staleness(t0 + timedelta(seconds=19)), [])
        stale_alerts = processor.check_staleness(t0 + timedelta(seconds=21))
        self.assertEqual(len(stale_alerts), 1)
        self.assertEqual(stale_alerts[0].rule_kind, "staleness")
        self.assertEqual(stale_alerts[0].state, "active")
        self.assertTrue(processor.get_liveness("cold-unit-01")[0].is_stale)

        processor.process(
            {
                "event_id": "ret-2",
                "device_id": "cold-unit-01",
                "channel": "temperature",
                "value": 4.2,
                "unit": "degC",
                "timestamp": (t0 + timedelta(seconds=22)).isoformat().replace("+00:00", "Z"),
            },
            received_at=t0 + timedelta(seconds=22),
            retained=True,
        )
        self.assertTrue(processor.get_liveness("cold-unit-01")[0].is_stale)

        processor.process(
            {
                "event_id": "live-2",
                "device_id": "cold-unit-01",
                "channel": "temperature",
                "value": 4.1,
                "unit": "degC",
                "timestamp": (t0 + timedelta(seconds=25)).isoformat().replace("+00:00", "Z"),
            },
            received_at=t0 + timedelta(seconds=25),
            retained=False,
        )
        self.assertFalse(processor.get_liveness("cold-unit-01")[0].is_stale)
        all_alerts = processor.get_alerts(device_id="cold-unit-01", channel="temperature")
        self.assertEqual([a.state for a in all_alerts], ["active", "recovered"])
        processor.close()

    def test_end_to_end_simulator_into_ingestion_processor(self) -> None:
        catalog = ConfigCatalog(config_root=CONFIG_ROOT)
        engine = SimulationEngine(catalog=catalog)
        processor = IngestionProcessor.from_catalog(
            config_root=CONFIG_ROOT,
            policy_id="cold_storage_policy",
            fleet_id="cold_storage_pilot",
        )
        origin = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
        for emission in engine.stream_by_id(
            fleet_id="cold_storage_pilot",
            scenario_id="dropout_and_duplicates",
            run_id="e2e-1",
            origin_utc=origin,
        ):
            rx = origin + timedelta(seconds=emission.emit_at_seconds)
            processor.process(emission.payload, received_at=rx)

        accepted = processor.store.query_outcomes(status="accepted")
        duplicates = processor.store.query_outcomes(status="duplicate")
        rejected = processor.store.query_outcomes(status="rejected")
        self.assertGreater(len(accepted), 0)
        self.assertGreater(len(duplicates), 0)
        self.assertGreater(len(rejected), 0)
        self.assertTrue(any("late" in o.quality_flags for o in accepted))
        processor.close()



    def test_out_of_order_normal_reading_does_not_reset_active_breach(self) -> None:
        processor = IngestionProcessor.from_catalog(
            config_root=CONFIG_ROOT,
            policy_id="cold_storage_policy",
            fleet_id="cold_storage_pilot",
        )
        try:
            t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
            r1 = processor.process_with_alerts(
                {
                    "event_id": "ooo-1",
                    "device_id": "cold-01",
                    "channel": "temperature",
                    "value": 9.5,
                    "unit": "C",
                    "timestamp": (t0 + timedelta(seconds=10)).isoformat(),
                },
                received_at=t0 + timedelta(seconds=10),
            )
            self.assertEqual(len(r1.alerts), 0)
            r2 = processor.process_with_alerts(
                {
                    "event_id": "ooo-delayed-normal",
                    "device_id": "cold-01",
                    "channel": "temperature",
                    "value": 3.0,
                    "unit": "C",
                    "timestamp": t0.isoformat(),
                },
                received_at=t0 + timedelta(seconds=20),
            )
            self.assertEqual(len(r2.alerts), 0)
            r3 = processor.process_with_alerts(
                {
                    "event_id": "ooo-2",
                    "device_id": "cold-01",
                    "channel": "temperature",
                    "value": 9.8,
                    "unit": "C",
                    "timestamp": (t0 + timedelta(seconds=45)).isoformat(),
                },
                received_at=t0 + timedelta(seconds=45),
            )
            self.assertTrue(any(a.state == "active" and a.rule_id == "temp_high" for a in r3.alerts))
        finally:
            processor.close()

if __name__ == "__main__":
    unittest.main()
