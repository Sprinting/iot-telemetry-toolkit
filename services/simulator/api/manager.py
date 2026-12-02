from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable

from simulator.api.schemas import RunSnapshot, RunStatus, SinkConfig, StartRunRequest
from simulator.engine.simulator import InMemorySink, SimulationEngine, TelemetrySink
from simulator.publishers.http import HttpSink
from simulator.publishers.mqtt import MqttSink
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import ScenarioSpec
from telemetry_core.contracts.telemetry import ScheduledEmission

SinkFactory = Callable[[SinkConfig], TelemetrySink]


def default_sink_factory(config: SinkConfig) -> TelemetrySink:
    if config.kind == "http":
        assert config.endpoint_url is not None
        return HttpSink(
            endpoint_url=config.endpoint_url,
            timeout_seconds=config.timeout_seconds,
            headers=config.headers or None,
            max_retries=config.max_retries,
        )
    if config.kind == "mqtt":
        assert config.broker_host is not None
        return MqttSink(
            host=config.broker_host,
            port=config.broker_port,
            topic_template=config.topic_template,
            qos=config.qos,
            retain=config.retain,
            username=config.username,
            password=config.password,
        )
    return InMemorySink()


@dataclass
class _ManagedRun:
    run_id: str
    fleet_id: str
    scenario_id: str
    sink_kind: str
    started_at_utc: datetime
    stop_event: threading.Event = field(default_factory=threading.Event)
    status: RunStatus = "running"
    emitted_count: int = 0
    finished_at_utc: datetime | None = None
    error: str | None = None
    thread: threading.Thread | None = None

    def snapshot(self) -> RunSnapshot:
        return RunSnapshot(
            run_id=self.run_id,
            fleet_id=self.fleet_id,
            scenario_id=self.scenario_id,
            status=self.status,
            sink_kind=self.sink_kind,
            emitted_count=self.emitted_count,
            started_at_utc=self.started_at_utc,
            finished_at_utc=self.finished_at_utc,
            error=self.error,
        )


class _CountingSink:
    def __init__(self, inner: TelemetrySink, on_emit: Callable[[], None]) -> None:
        self._inner = inner
        self._on_emit = on_emit

    def emit(self, emission: ScheduledEmission) -> None:
        self._inner.emit(emission)
        self._on_emit()


class SimulationRunManager:
    def __init__(
        self,
        catalog: ConfigCatalog,
        engine: SimulationEngine | None = None,
        sink_factory: SinkFactory | None = None,
    ) -> None:
        self._catalog = catalog
        self._engine = engine or SimulationEngine(catalog=catalog)
        self._sink_factory = sink_factory or default_sink_factory
        self._lock = threading.Lock()
        self._runs: dict[str, _ManagedRun] = {}

    def start_run(self, request: StartRunRequest) -> RunSnapshot:
        fleet = self._catalog.get_fleet(request.fleet_id)
        scenario = self._catalog.get_scenario(request.scenario_id)
        updates = {
            key: value
            for key, value in (("seed", request.seed), ("time_scale", request.time_scale))
            if value is not None
        }
        if updates:
            scenario = ScenarioSpec.model_validate(scenario.model_dump() | updates)

        run_id = request.run_id or f"run-{uuid.uuid4().hex[:12]}"
        sink = self._sink_factory(request.sink)
        managed = _ManagedRun(
            run_id=run_id,
            fleet_id=request.fleet_id,
            scenario_id=request.scenario_id,
            sink_kind=request.sink.kind,
            started_at_utc=datetime.now(timezone.utc),
        )

        with self._lock:
            if run_id in self._runs:
                self._close_sink(sink)
                raise ValueError(f"Run '{run_id}' already exists")
            self._runs[run_id] = managed

        def _increment() -> None:
            with self._lock:
                managed.emitted_count += 1

        def _worker() -> None:
            counting_sink = _CountingSink(sink, _increment)
            try:
                self._engine.run_paced(
                    fleet=fleet,
                    scenario=scenario,
                    sink=counting_sink,
                    run_id=run_id,
                    origin_utc=request.origin_utc,
                    stop_event=managed.stop_event,
                )
                with self._lock:
                    managed.status = "stopped" if managed.stop_event.is_set() else "completed"
                    managed.finished_at_utc = datetime.now(timezone.utc)
            except Exception as exc:
                with self._lock:
                    managed.status = "failed"
                    managed.error = str(exc)
                    managed.finished_at_utc = datetime.now(timezone.utc)
            finally:
                self._close_sink(sink)

        thread = threading.Thread(target=_worker, name=f"sim-{run_id}", daemon=True)
        managed.thread = thread
        thread.start()
        with self._lock:
            return managed.snapshot()

    def stop_run(self, run_id: str, wait_timeout: float = 2.0) -> RunSnapshot:
        with self._lock:
            managed = self._runs.get(run_id)
            if managed is None:
                raise KeyError(f"Run '{run_id}' not found")
            managed.stop_event.set()
            thread = managed.thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=wait_timeout)
        with self._lock:
            return managed.snapshot()

    def get_run(self, run_id: str) -> RunSnapshot:
        with self._lock:
            managed = self._runs.get(run_id)
            if managed is None:
                raise KeyError(f"Run '{run_id}' not found")
            return managed.snapshot()

    def list_runs(self) -> list[RunSnapshot]:
        with self._lock:
            return [run.snapshot() for run in self._runs.values()]

    def shutdown(self, wait_timeout: float = 2.0) -> None:
        with self._lock:
            runs = list(self._runs.values())
            for run in runs:
                run.stop_event.set()
        for run in runs:
            if run.thread is not None and run.thread.is_alive():
                run.thread.join(timeout=wait_timeout)

    @staticmethod
    def _close_sink(sink: TelemetrySink) -> None:
        close = getattr(sink, "close", None)
        if callable(close):
            close()
