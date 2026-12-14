from __future__ import annotations

import asyncio
import unittest
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

from ingestion.api.broker import EventBroker
from ingestion.clock import ManualClock
from ingestion.main import create_app

CONFIG_ROOT = Path(__file__).resolve().parents[2] / "config"


class TestIngestionApi(unittest.TestCase):
    def _make_client(self, initial_time: datetime | None = None) -> tuple[TestClient, ManualClock]:
        clock = ManualClock(initial_time or datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc))
        app = create_app(
            config_root=CONFIG_ROOT,
            policy_id="cold_storage_policy",
            db_path=":memory:",
            staleness_interval_seconds=0.0,
            clock=clock,
            enable_test_clock=True,
        )
        return TestClient(app), clock

    def test_health_profiles_and_http_single_and_batch_ingestion(self) -> None:
        client, _ = self._make_client()
        with client:
            health = client.get("/health")
            self.assertEqual(health.status_code, 200)
            self.assertEqual(health.json(), {"status": "ok"})

            profiles_resp = client.get("/v1/profiles")
            self.assertEqual(profiles_resp.status_code, 200)
            profile_ids = [item["profile_id"] for item in profiles_resp.json()]
            self.assertIn("cold_storage", profile_ids)
            self.assertIn("door_and_hvac", profile_ids)

            single = client.post(
                "/v1/telemetry",
                json={
                    "event_id": "http-evt-1",
                    "device_id": "cold-unit-01",
                    "channel": "temperature",
                    "value": 4.2,
                    "unit": "degC",
                    "timestamp": "2026-01-01T00:00:00Z",
                    "metadata": {"profile_id": "cold_storage"},
                },
            )
            self.assertEqual(single.status_code, 202)
            body = single.json()
            self.assertEqual(body["accepted"], 1)
            self.assertEqual(body["outcomes"][0]["normalized_value"], 4.2)

            vendor_batch = client.post(
                "/v1/telemetry",
                headers={"X-Source-Id": "cold_storage_vendor"},
                json=[
                    {
                        "message_id": "vendor-msg-1",
                        "sent_at": "2026-01-01T00:00:01Z",
                        "device": {"id": "cold-unit-02", "fw": "3.0.1"},
                        "metrics": {"temp_f": 41.0, "rh": 52.0, "rh_unit": "%"},
                    }
                ],
            )
            self.assertEqual(vendor_batch.status_code, 202)
            vendor_body = vendor_batch.json()
            self.assertEqual(vendor_body["accepted"], 2)
            self.assertEqual(vendor_body["outcomes"][0]["source_id"], "cold_storage_vendor")
            self.assertEqual(vendor_body["outcomes"][0]["normalized_value"], 5.0)

            readings = client.get("/v1/readings", params={"device_id": "cold-unit-02"})
            self.assertEqual(readings.status_code, 200)
            self.assertEqual(len(readings.json()), 2)

            devices = client.get("/v1/devices")
            self.assertEqual(devices.status_code, 200)
            device_ids = [item["device_id"] for item in devices.json()]
            self.assertEqual(device_ids, ["cold-unit-01", "cold-unit-02"])

    def test_manual_clock_admin_endpoint_triggers_staleness_and_recovery(self) -> None:
        client, clock = self._make_client(datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc))
        with client:
            res = client.post(
                "/v1/telemetry",
                json={
                    "event_id": "stale-1",
                    "device_id": "cold-unit-01",
                    "channel": "temperature",
                    "value": 4.0,
                    "unit": "degC",
                    "timestamp": "2026-01-01T00:00:00Z",
                    "metadata": {"profile_id": "cold_storage"},
                },
            )
            self.assertEqual(res.status_code, 202)

            adv = client.post("/v1/admin/clock", json={"advance_seconds": 20.0})
            self.assertEqual(adv.status_code, 200)
            adv_body = adv.json()
            self.assertEqual(len(adv_body["alerts"]), 1)
            self.assertEqual(adv_body["alerts"][0]["rule_kind"], "staleness")
            self.assertEqual(adv_body["alerts"][0]["state"], "active")

            devices = client.get("/v1/devices", params={"device_id": "cold-unit-01"}).json()
            self.assertTrue(devices[0]["channels"][0]["is_stale"])

            clock.advance(2.0)
            rec = client.post(
                "/v1/telemetry",
                json={
                    "event_id": "stale-2",
                    "device_id": "cold-unit-01",
                    "channel": "temperature",
                    "value": 4.1,
                    "unit": "degC",
                    "timestamp": "2026-01-01T00:00:22Z",
                    "metadata": {"profile_id": "cold_storage"},
                },
            )
            self.assertEqual(rec.status_code, 202)
            self.assertEqual(rec.json()["alerts"][0]["state"], "recovered")

            all_alerts = client.get("/v1/alerts", params={"device_id": "cold-unit-01"}).json()
            self.assertEqual([item["state"] for item in all_alerts], ["active", "recovered"])

    def test_event_broker_publishes_and_formats_sse_frames(self) -> None:
        async def run_broker_check() -> tuple[str, dict[str, str]]:
            broker = EventBroker()
            entry = broker.subscribe()
            _, queue = entry
            broker.publish("telemetry", {"event_id": "sse-1", "status": "accepted"})
            item = await asyncio.wait_for(queue.get(), timeout=1.0)
            broker.unsubscribe(entry)
            assert item is not None
            return item

        event_type, payload = asyncio.run(run_broker_check())
        self.assertEqual(event_type, "telemetry")
        self.assertEqual(payload["event_id"], "sse-1")
        frame = EventBroker.format_sse(event_type, payload)
        self.assertTrue(frame.startswith("event: telemetry\ndata: "))
        self.assertTrue(frame.endswith("\n\n"))

    def test_newest_first_ordering_and_cors_headers(self) -> None:
        client, clock = self._make_client(datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc))
        with client:
            for idx in (1, 2):
                clock.advance(1.0)
                client.post(
                    "/v1/telemetry",
                    json={
                        "event_id": f"ord-{idx}",
                        "device_id": "cold-unit-01",
                        "channel": "temperature",
                        "value": 4.0 + idx,
                        "unit": "degC",
                        "timestamp": f"2026-01-01T00:00:0{idx}Z",
                        "metadata": {"profile_id": "cold_storage"},
                    },
                )
            asc = client.get("/v1/readings", headers={"Origin": "http://localhost:8080"})
            self.assertEqual(asc.headers.get("access-control-allow-origin"), "*")
            self.assertEqual([item["event_id"] for item in asc.json()], ["ord-1", "ord-2"])
            desc = client.get("/v1/readings", params={"newest_first": "true"})
            self.assertEqual([item["event_id"] for item in desc.json()], ["ord-2", "ord-1"])

    def test_unknown_source_id_rejected_and_persisted(self) -> None:
        import tempfile
        with tempfile.TemporaryDirectory() as tmp_dir:
            app = create_app(
                config_root=Path("config"),
                policy_id="cold_storage_policy",
                db_path=Path(tmp_dir) / "unknown_source.db",
                staleness_interval_seconds=0.0,
            )
            with TestClient(app) as client:
                resp = client.post(
                    "/v1/telemetry?source_id=nonexistent_source",
                    json={"device_id": "cs-01", "channel": "temperature", "value": 4.0},
                )
                self.assertEqual(resp.status_code, 202)
                body = resp.json()
                self.assertEqual(body["outcomes"][0]["status"], "rejected")
                readings = client.get("/v1/readings").json()
                self.assertEqual(len(readings), 1)
                self.assertEqual(readings[0]["source_id"], "nonexistent_source")
