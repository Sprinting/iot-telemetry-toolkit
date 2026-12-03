from __future__ import annotations

import json
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx

from simulator.engine.clock import VirtualClock
from simulator.engine.simulator import InMemorySink, SimulationEngine
from simulator.publishers.http import HttpSink
from simulator.publishers.mqtt import MqttSink
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import FleetMemberSpec, FleetSpec, ScenarioSpec
from telemetry_core.contracts.telemetry import ScheduledEmission


def _sample_emission() -> ScheduledEmission:
    return ScheduledEmission(
        emit_at_seconds=0.0,
        device_id="cold-unit-01",
        channel="temperature",
        sequence=1,
        payload={
            "event_id": "evt-001",
            "device_id": "cold-unit-01",
            "channel": "temperature",
            "value": 4.2,
            "unit": "degC",
            "timestamp": "2026-01-01T00:00:00Z",
            "metadata": {"profile_id": "cold_storage", "sequence": 1},
        },
    )


class _FakeMqttClient:
    def __init__(self, rc: int = 0) -> None:
        self.rc = rc
        self.published: list[tuple[str, dict[str, Any], int, bool]] = []
        self.disconnected = False

    def publish(self, topic: str, payload: str, qos: int = 0, retain: bool = False) -> Any:
        self.published.append((topic, json.loads(payload), qos, retain))
        return SimpleNamespace(rc=self.rc)

    def loop_stop(self) -> None:
        return None

    def disconnect(self) -> None:
        self.disconnected = True


class TestClockAndPublishers(unittest.TestCase):
    def test_virtual_clock_and_run_paced_interruptible(self) -> None:
        stop_event = threading.Event()
        clock = VirtualClock(origin_utc=datetime(2026, 1, 1, tzinfo=timezone.utc), time_scale=1.0)
        timer = threading.Timer(0.05, stop_event.set)
        timer.start()
        try:
            started = time.monotonic()
            completed = clock.sleep_until(10.0, stop_event=stop_event)
            elapsed = time.monotonic() - started
        finally:
            timer.cancel()
        self.assertFalse(completed)
        self.assertLess(elapsed, 1.0)

        catalog = ConfigCatalog(config_root=Path(__file__).resolve().parents[2] / "config")
        engine = SimulationEngine(catalog=catalog)
        fleet = FleetSpec(
            version="1.0",
            fleet_id="f1",
            members=[FleetMemberSpec(profile_id="cold_storage", device_prefix="cold-unit", count=1)],
        )
        scenario = ScenarioSpec(
            version="1.0",
            scenario_id="slow",
            seed=1,
            duration_seconds=60.0,
            time_scale=1.0,
        )
        sink = InMemorySink()
        run_stop = threading.Event()
        stopper = threading.Timer(0.05, run_stop.set)
        stopper.start()
        try:
            count = engine.run_paced(fleet=fleet, scenario=scenario, sink=sink, stop_event=run_stop)
        finally:
            stopper.cancel()
        self.assertEqual(count, 2)
        self.assertEqual(len(sink.emissions), 2)

    def test_http_sink_posts_payload_with_headers_and_retries(self) -> None:
        received: list[tuple[str, dict[str, Any], str | None]] = []
        attempts = {"count": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            attempts["count"] += 1
            if attempts["count"] == 1:
                return httpx.Response(503, request=request)
            received.append(
                (str(request.url), json.loads(request.content.decode("utf-8")), request.headers.get("x-api-key"))
            )
            return httpx.Response(202, request=request)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        emission = _sample_emission()
        with HttpSink(
            endpoint_url="http://ingestion.local/v1/telemetry",
            headers={"x-api-key": "secret"},
            max_retries=1,
            client=client,
        ) as sink:
            sink.emit(emission)
        client.close()

        self.assertEqual(attempts["count"], 2)
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0][0], "http://ingestion.local/v1/telemetry")
        self.assertEqual(received[0][1]["event_id"], "evt-001")
        self.assertEqual(received[0][2], "secret")

    def test_http_sink_raises_after_exhausting_retries(self) -> None:
        client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(500, request=req)))
        sink = HttpSink(endpoint_url="http://ingestion.local/v1/telemetry", max_retries=1, client=client)
        with self.assertRaises(httpx.HTTPStatusError):
            sink.emit(_sample_emission())
        client.close()

    def test_mqtt_sink_formats_topic_and_checks_rc(self) -> None:
        fake = _FakeMqttClient(rc=0)
        sink = MqttSink(
            topic_template="iot/{device_id}/{channel}",
            qos=2,
            retain=True,
            client=fake,
        )
        sink.emit(_sample_emission())
        self.assertEqual(len(fake.published), 1)
        topic, payload, qos, retain = fake.published[0]
        self.assertEqual(topic, "iot/cold-unit-01/temperature")
        self.assertEqual(payload["value"], 4.2)
        self.assertEqual(qos, 2)
        self.assertTrue(retain)

        failing = _FakeMqttClient(rc=4)
        bad_sink = MqttSink(client=failing)
        with self.assertRaises(RuntimeError):
            bad_sink.emit(_sample_emission())


if __name__ == "__main__":
    unittest.main()
