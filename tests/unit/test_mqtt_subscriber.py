from __future__ import annotations

import json
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from ingestion.clock import ManualClock
from ingestion.inputs.mqtt import MqttTelemetrySubscriber
from ingestion.processor import IngestionProcessor

CONFIG_ROOT = Path(__file__).resolve().parents[2] / "config"


class _FakeMqttClient:
    def __init__(self) -> None:
        self.on_connect: Any = None
        self.on_message: Any = None
        self.subscriptions: list[tuple[str, int]] = []

    def subscribe(self, topic: str, qos: int = 0) -> None:
        self.subscriptions.append((topic, qos))


class TestMqttSubscriber(unittest.TestCase):
    def _build_processor(self) -> IngestionProcessor:
        return IngestionProcessor.from_catalog(
            config_root=CONFIG_ROOT,
            policy_id="cold_storage_policy",
            db_path=":memory:",
        )

    def test_mqtt_subscriptions_vendor_mapping_and_retained_isolation(self) -> None:
        processor = self._build_processor()
        clock = ManualClock(datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc))
        fake_client = _FakeMqttClient()
        subscriber = MqttTelemetrySubscriber(
            processor=processor,
            client=fake_client,
            clock=clock,
        )
        try:
            subscriber._on_connect(fake_client, None, None, 0)
            topics = [topic for topic, _ in fake_client.subscriptions]
            self.assertIn("telemetry/#", topics)
            self.assertIn("vendors/cold_storage/+/telemetry", topics)

            vendor_msg = SimpleNamespace(
                topic="vendors/cold_storage/unit-01/telemetry",
                payload=json.dumps(
                    {
                        "message_id": "mqtt-v-1",
                        "sent_at": "2026-01-01T00:00:00Z",
                        "device": {"id": "cold-unit-01", "fw": "2.2.0"},
                        "metrics": {"temp_f": 41.0, "rh": 55.0, "rh_unit": "%"},
                    }
                ).encode("utf-8"),
                retain=True,
            )
            fake_client.on_message(fake_client, None, vendor_msg)

            outcomes = processor.get_outcomes(device_id="cold-unit-01")
            self.assertEqual(len(outcomes), 2)
            self.assertEqual(outcomes[0].source_id, "cold_storage_mqtt")
            self.assertEqual(outcomes[0].normalized_value, 5.0)
            self.assertTrue(outcomes[0].retained)
            self.assertEqual(processor.get_liveness(device_id="cold-unit-01"), [])

            bad_msg = SimpleNamespace(
                topic="telemetry/cold-unit-01/temperature",
                payload=b"{not-valid-json",
                retain=False,
            )
            fake_client.on_message(fake_client, None, bad_msg)
            rejected = processor.get_outcomes(status="rejected")
            self.assertEqual(len(rejected), 1)
        finally:
            processor.close()

    def test_http_and_mqtt_produce_equivalent_outcomes_for_same_event(self) -> None:
        rx_time = datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc)
        event = {
            "event_id": "equiv-1",
            "device_id": "cold-unit-01",
            "channel": "temperature",
            "value": 50.0,
            "unit": "degF",
            "timestamp": "2026-01-01T00:00:00Z",
            "metadata": {"profile_id": "cold_storage"},
        }
        http_proc = self._build_processor()
        mqtt_proc = self._build_processor()
        try:
            http_outcomes = http_proc.process(raw_payload=event, received_at=rx_time)
            subscriber = MqttTelemetrySubscriber(
                processor=mqtt_proc,
                client=_FakeMqttClient(),
                clock=ManualClock(rx_time),
            )
            mqtt_outcomes = subscriber.handle_message(
                topic="telemetry/cold-unit-01/temperature",
                payload=json.dumps(event),
                retain=False,
            )
            self.assertEqual(len(http_outcomes), 1)
            self.assertEqual(len(mqtt_outcomes), 1)
            self.assertEqual(http_outcomes[0].model_dump(), mqtt_outcomes[0].model_dump())
        finally:
            http_proc.close()
            mqtt_proc.close()
