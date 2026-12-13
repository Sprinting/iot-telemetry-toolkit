from __future__ import annotations

import json
from typing import Any

import paho.mqtt.client as mqtt

from ingestion.api.broker import EventBroker
from ingestion.clock import IngestionClock, SystemClock
from ingestion.processor import IngestionProcessor
from telemetry_core.contracts.outcomes import IngestionOutcome


class MqttTelemetrySubscriber:
    def __init__(
        self,
        processor: IngestionProcessor,
        host: str = "localhost",
        port: int = 1883,
        default_topic: str = "telemetry/#",
        default_qos: int = 1,
        username: str | None = None,
        password: str | None = None,
        keepalive: int = 60,
        client: Any | None = None,
        broker: EventBroker | None = None,
        clock: IngestionClock | None = None,
    ) -> None:
        self._processor = processor
        self._broker = broker
        self._clock = clock or SystemClock()
        self._host = host
        self._port = port
        self._default_topic = default_topic
        self._default_qos = default_qos
        self._keepalive = keepalive
        self._owns_client = client is None
        self._started = False
        self._topic_sources: list[tuple[str, int, str]] = [
            (spec.mqtt_topic, spec.qos, spec.source_id)
            for spec in processor.sources.values()
            if spec.transport == "mqtt" and spec.mqtt_topic is not None
        ]
        if client is not None:
            self._client = client
        else:
            self._client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
            if username is not None:
                self._client.username_pw_set(username, password)
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message

    def _subscriptions(self) -> list[tuple[str, int]]:
        subs: list[tuple[str, int]] = [(self._default_topic, self._default_qos)]
        seen = {self._default_topic}
        for topic_filter, qos, _ in self._topic_sources:
            if topic_filter not in seen:
                subs.append((topic_filter, qos))
                seen.add(topic_filter)
        return subs

    def resolve_source_id(self, topic: str) -> str | None:
        for topic_filter, _, source_id in self._topic_sources:
            if mqtt.topic_matches_sub(topic_filter, topic):
                return source_id
        return None

    def _on_connect(
        self,
        client: Any,
        _userdata: Any,
        _flags: Any,
        reason_code: Any,
        _properties: Any = None,
    ) -> None:
        if reason_code == 0 or getattr(reason_code, "is_failure", False) is False:
            for topic_filter, qos in self._subscriptions():
                client.subscribe(topic_filter, qos=qos)

    def _on_message(self, _client: Any, _userdata: Any, message: Any) -> None:
        self.handle_message(
            topic=str(getattr(message, "topic", "")),
            payload=getattr(message, "payload", b""),
            retain=bool(getattr(message, "retain", False)),
        )

    def handle_message(
        self,
        topic: str,
        payload: bytes | str,
        retain: bool = False,
    ) -> list[IngestionOutcome]:
        raw_text = payload.decode("utf-8", errors="replace") if isinstance(payload, (bytes, bytearray)) else payload
        try:
            decoded: Any = json.loads(raw_text)
        except json.JSONDecodeError:
            decoded = raw_text
        source_id = self.resolve_source_id(topic)
        result = self._processor.process_with_alerts(
            raw_payload=decoded,
            source_id=source_id,
            received_at=self._clock.now(),
            retained=retain,
        )
        if self._broker is not None:
            for outcome in result.outcomes:
                self._broker.publish("telemetry", outcome.model_dump(mode="json"))
            for alert in result.alerts:
                self._broker.publish("alert", alert.model_dump(mode="json"))
        return result.outcomes

    def start(self) -> None:
        if self._started:
            return
        if self._owns_client:
            self._client.connect(self._host, self._port, keepalive=self._keepalive)
            self._client.loop_start()
        self._started = True

    def stop(self) -> None:
        if not self._started:
            return
        if self._owns_client:
            self._client.loop_stop()
            self._client.disconnect()
        self._started = False
