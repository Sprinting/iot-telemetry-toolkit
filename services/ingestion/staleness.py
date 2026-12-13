from __future__ import annotations

import threading

from ingestion.api.broker import EventBroker
from ingestion.clock import IngestionClock, SystemClock
from ingestion.processor import IngestionProcessor
from telemetry_core.contracts.outcomes import AlertEvent


class StalenessSweeper:
    def __init__(
        self,
        processor: IngestionProcessor,
        interval_seconds: float = 1.0,
        broker: EventBroker | None = None,
        clock: IngestionClock | None = None,
    ) -> None:
        if interval_seconds <= 0.0:
            raise ValueError("interval_seconds must be positive")
        self._processor = processor
        self._interval_seconds = interval_seconds
        self._broker = broker
        self._clock = clock or SystemClock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def run_once(self) -> list[AlertEvent]:
        alerts = self._processor.check_staleness(now=self._clock.now())
        if self._broker is not None:
            for alert in alerts:
                self._broker.publish("alert", alert.model_dump(mode="json"))
        return alerts

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def _loop(self) -> None:
        while not self._stop_event.wait(timeout=self._interval_seconds):
            self.run_once()
