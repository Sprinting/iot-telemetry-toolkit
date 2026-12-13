from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import paho.mqtt.client as mqtt

from ingestion.api.broker import EventBroker
from ingestion.processor import IngestionProcessor, ProcessResult
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import SourceMappingSpec


class MqttTelemetrySubscriber:
    def __init__(
        self,
        processor: IngestionProcessor,
        catalog: ConfigCatalog,
        broker: EventBroker | None = None,
        host: str = "localhost",
        port: int = 1883,
        default_topic: str = "telemetry/#",
        username: str | None = None,
        password: str | None = None,
        client_factory: Any = None,
    ) -> None:
        self.processor = processor
        self.catalog = catalog
        self.broker = broker
        self.host = host
        self.port = port
        self.default_topic = default_topic
        self.username = username
        self.password = password
        self._client_factory = client_factory or mqtt.Client
        self._client: Any = None
        self._topic_sources: list[tuple[str, SourceMappingSpec]] = [
            (source.mqtt_topic, source)
            for source in self.catalog.sources.values()
            if source.mqtt_topic
        ]

    def _resolve_source_id(self, topic: str) -> str | None:
        for pattern, spec in self._topic_sources:
            if mqtt.topic_matches_sub(pattern, topic):
                return spec.id
        return None

    def handle_message(self, topic: str, payload: bytes, retained: bool = False) -> ProcessResult:
        raw_text = payload.decode("utf-8", errors="replace")
        try:
            decoded: Any = json.loads(raw_text)
        except json.JSONDecodeError:
            decoded = raw_text
        result = self.processor.process_with_alerts(
            raw_payload=decoded,
            source_id=self._resolve_source_id(topic),
            received_at=datetime.now(timezone.utc),
            retained=retained,
        )
        if self.broker is not None:
            for outcome in result.outcomes:
                self.broker.publish("telemetry", outcome.model_dump(mode="json"))
            for alert in result.alerts:
                self.broker.publish("alert", alert.model_dump(mode="json"))
        return result

    def _on_connect(self, client: Any, userdata: Any, flags: Any, rc: Any, properties: Any = None) -> None:
        subscribed: set[str] = set()
        for pattern, spec in self._topic_sources:
            client.subscribe(pattern, qos=spec.qos)
            subscribed.add(pattern)
        if self.default_topic and self.default_topic not in subscribed:
            client.subscribe(self.default_topic, qos=0)

    def _on_message(self, client: Any, userdata: Any, msg: Any) -> None:
        self.handle_message(topic=msg.topic, payload=msg.payload, retained=bool(getattr(msg, "retain", False)))

    def start(self) -> None:
        client = self._client_factory()
        if self.username:
            client.username_pw_set(self.username, self.password)
        client.on_connect = self._on_connect
        client.on_message = self._on_message
        client.connect(self.host, self.port, keepalive=60)
        client.loop_start()
        self._client = client

    def stop(self) -> None:
        if self._client is not None:
            self._client.loop_stop()
            self._client.disconnect()
            self._client = None
