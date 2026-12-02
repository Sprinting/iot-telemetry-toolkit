from __future__ import annotations

import json
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
from fastapi.testclient import TestClient

from simulator.api.schemas import SinkConfig
from simulator.engine.simulator import InMemorySink, TelemetrySink
from simulator.main import create_app
from simulator.publishers.http import HttpSink
from simulator.publishers.mqtt import MqttSink

CONFIG_ROOT = Path(__file__).resolve().parents[2] / "config"


class _FakeMqttClient:
    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any]]] = []

    def publish(self, topic: str, payload: str, qos: int = 0, retain: bool = False) -> Any:
        self.published.append((topic, json.loads(payload)))
        return SimpleNamespace(rc=0)


class TestSimulatorApi(unittest.TestCase):
    def _wait_for_terminal(self, client: TestClient, run_id: str, timeout: float = 3.0) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            body = client.get(f"/v1/runs/{run_id}").json()
            if body["status"] in {"completed", "stopped", "failed"}:
                return body
            time.sleep(0.02)
        self.fail(f"Run {run_id} did not reach terminal state in time")

    def test_health_and_catalog_endpoints(self) -> None:
        app = create_app(config_root=CONFIG_ROOT)
        with TestClient(app) as client:
            self.assertEqual(client.get("/health").json(), {"status": "ok"})
            catalog = client.get("/v1/catalog").json()
            self.assertIn("cold_storage", catalog["profiles"])
            self.assertIn("door_and_hvac", catalog["profiles"])
            self.assertIn("cold_storage_pilot", catalog["fleets"])
            self.assertIn("cold_storage_excursion", catalog["scenarios"])

    def test_start_inspect_and_complete_with_http_and_mqtt_sinks(self) -> None:
        http_received: list[dict[str, Any]] = []
        mqtt_fake = _FakeMqttClient()
        mock_http_client = httpx.Client(
            transport=httpx.MockTransport(
                lambda req: (
                    http_received.append(json.loads(req.content.decode("utf-8"))),
                    httpx.Response(200, request=req),
                )[1]
            )
        )

        def sink_factory(cfg: SinkConfig) -> TelemetrySink:
            if cfg.kind == "http":
                assert cfg.endpoint_url is not None
                return HttpSink(endpoint_url=cfg.endpoint_url, client=mock_http_client)
            if cfg.kind == "mqtt":
                return MqttSink(topic_template=cfg.topic_template, client=mqtt_fake)
            return InMemorySink()

        app = create_app(config_root=CONFIG_ROOT, sink_factory=sink_factory)
        with TestClient(app) as client:
            http_resp = client.post(
                "/v1/runs",
                json={
                    "fleet_id": "cold_storage_pilot",
                    "scenario_id": "cold_storage_excursion",
                    "run_id": "api-http-1",
                    "time_scale": 100000.0,
                    "sink": {"kind": "http", "endpoint_url": "http://ingestion.local/v1/telemetry"},
                },
            )
            self.assertEqual(http_resp.status_code, 201)
            done_http = self._wait_for_terminal(client, "api-http-1")
            self.assertEqual(done_http["status"], "completed")
            self.assertGreater(done_http["emitted_count"], 0)
            self.assertEqual(len(http_received), done_http["emitted_count"])

            mqtt_resp = client.post(
                "/v1/runs",
                json={
                    "fleet_id": "cold_storage_pilot",
                    "scenario_id": "cold_storage_excursion",
                    "run_id": "api-mqtt-1",
                    "time_scale": 100000.0,
                    "sink": {"kind": "mqtt", "broker_host": "mosquitto"},
                },
            )
            self.assertEqual(mqtt_resp.status_code, 201)
            done_mqtt = self._wait_for_terminal(client, "api-mqtt-1")
            self.assertEqual(done_mqtt["status"], "completed")
            self.assertEqual(len(mqtt_fake.published), done_mqtt["emitted_count"])

            runs = client.get("/v1/runs").json()
            self.assertEqual({r["run_id"] for r in runs}, {"api-http-1", "api-mqtt-1"})

        mock_http_client.close()

    def test_stop_active_run_and_error_responses(self) -> None:
        app = create_app(config_root=CONFIG_ROOT)
        with TestClient(app) as client:
            started = client.post(
                "/v1/runs",
                json={
                    "fleet_id": "cold_storage_pilot",
                    "scenario_id": "cold_storage_excursion",
                    "run_id": "slow-run",
                    "time_scale": 1.0,
                },
            )
            self.assertEqual(started.status_code, 201)

            dup = client.post(
                "/v1/runs",
                json={
                    "fleet_id": "cold_storage_pilot",
                    "scenario_id": "cold_storage_excursion",
                    "run_id": "slow-run",
                },
            )
            self.assertEqual(dup.status_code, 409)

            stopped = client.post("/v1/runs/slow-run/stop")
            self.assertEqual(stopped.status_code, 200)
            self.assertEqual(stopped.json()["status"], "stopped")

            missing_fleet = client.post(
                "/v1/runs",
                json={"fleet_id": "does_not_exist", "scenario_id": "cold_storage_excursion"},
            )
            self.assertEqual(missing_fleet.status_code, 404)
            self.assertEqual(client.get("/v1/runs/unknown").status_code, 404)


if __name__ == "__main__":
    unittest.main()
