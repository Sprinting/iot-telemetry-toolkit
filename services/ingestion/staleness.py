from __future__ import annotations

import threading
from datetime import datetime, timezone

from ingestion.api.broker import EventBroker
from ingestion.processor import IngestionProcessor
from telemetry_core.contracts.outcomes import AlertEvent


class StalenessSweeper:
    def __init__(
        self,
        processor: IngestionProcessor,
        broker: EventBroker | None = None,
        interval_seconds: float = 1.0,
    ) -> None:
        self.processor = processor
        self.broker = broker
        self.interval_seconds = interval_seconds
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def sweep_once(self) -> list[AlertEvent]:
        alerts = self.processor.check_staleness(now=datetime.now(timezone.utc))
        if self.broker is not None:
            for alert in alerts:
                self.broker.publish("alert", alert.model_dump(mode="json"))
        return alerts

    def _run_loop(self) -> None:
        while not self._stop_event.wait(self.interval_seconds):
            self.sweep_once()

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None
