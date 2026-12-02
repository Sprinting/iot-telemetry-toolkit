from __future__ import annotations

import json
from typing import Any, Self

import paho.mqtt.client as mqtt

from telemetry_core.contracts.telemetry import ScheduledEmission


class MqttSink:
    def __init__(
        self,
        host: str = "localhost",
        port: int = 1883,
        topic_template: str = "telemetry/{device_id}/{channel}",
        qos: int = 1,
        retain: bool = False,
        keepalive: int = 60,
        username: str | None = None,
        password: str | None = None,
        client: Any | None = None,
    ) -> None:
        if qos not in (0, 1, 2):
            raise ValueError("qos must be 0, 1, or 2")
        self._host = host
        self._port = port
        self._topic_template = topic_template
        self._qos = qos
        self._retain = retain
        self._keepalive = keepalive
        self._owns_client = client is None
        self._connected = client is not None
        self._last_publish_info: Any = None
        if client is not None:
            self._client = client
        else:
            self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
            if username is not None:
                self._client.username_pw_set(username, password)

    def _ensure_connected(self) -> None:
        if not self._connected:
            self._client.connect(self._host, self._port, self._keepalive)
            self._client.loop_start()
            self._connected = True

    def emit(self, emission: ScheduledEmission) -> None:
        self._ensure_connected()
        topic = self._topic_template.format(
            device_id=emission.device_id,
            channel=emission.channel,
        )
        payload = json.dumps(emission.payload)
        info = self._client.publish(topic, payload, qos=self._qos, retain=self._retain)
        rc = getattr(info, "rc", 0)
        if rc != 0:
            raise RuntimeError(f"MQTT publish failed for topic '{topic}' with rc={rc}")
        self._last_publish_info = info

    def close(self) -> None:
        if self._last_publish_info is not None:
            wait_fn = getattr(self._last_publish_info, "wait_for_publish", None)
            if callable(wait_fn):
                wait_fn(timeout=5.0)
            self._last_publish_info = None
        if self._owns_client and self._connected:
            self._client.loop_stop()
            self._client.disconnect()
            self._connected = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
