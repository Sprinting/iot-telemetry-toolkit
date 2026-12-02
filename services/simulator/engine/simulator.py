from __future__ import annotations

import heapq
import random
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterator, Protocol

from simulator.encoders.base import CanonicalPayloadEncoder, PayloadEncoder
from simulator.engine.clock import VirtualClock
from simulator.engine.fleet import SimulatedChannel, SimulatedDevice, materialize_fleet
from simulator.engine.rng import derive_child_rng
from simulator.faults.base import CompiledFault, FaultRegistry
from simulator.faults.builtins import _is_numeric, default_fault_registry
from simulator.signals.base import SignalRegistry
from simulator.signals.builtins import default_signal_registry
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import FleetSpec, ScenarioSpec
from telemetry_core.contracts.telemetry import (
    ScheduledEmission,
    TelemetryReading,
    TickContext,
    deterministic_event_id,
)

_CANONICAL_FIELDS = frozenset(TelemetryReading.model_fields)
_REQUIRED_CANONICAL_FIELDS = frozenset(
    name for name, info in TelemetryReading.model_fields.items() if info.is_required()
)


class TelemetrySink(Protocol):
    def emit(self, emission: ScheduledEmission) -> None: ...


class InMemorySink:
    def __init__(self) -> None:
        self.emissions: list[ScheduledEmission] = []

    def emit(self, emission: ScheduledEmission) -> None:
        self.emissions.append(emission)


@dataclass(order=True)
class _TickItem:
    elapsed_seconds: float
    device_id: str
    channel_name: str
    sequence: int
    device: SimulatedDevice = field(compare=False)
    channel: SimulatedChannel = field(compare=False)


@dataclass(order=True)
class _DelayedItem:
    emit_at_seconds: float
    device_id: str
    channel_name: str
    sequence: int
    order_index: int
    emission: ScheduledEmission = field(compare=False)


class SimulationEngine:
    def __init__(
        self,
        catalog: ConfigCatalog,
        signal_registry: SignalRegistry | None = None,
        fault_registry: FaultRegistry | None = None,
        encoder: PayloadEncoder | None = None,
    ) -> None:
        self._catalog = catalog
        self._signal_registry = signal_registry or default_signal_registry()
        self._fault_registry = fault_registry or default_fault_registry()
        self._encoder = encoder or CanonicalPayloadEncoder()

    def _compile_run(
        self,
        fleet: FleetSpec,
        scenario: ScenarioSpec,
    ) -> tuple[list[SimulatedDevice], list[CompiledFault]]:
        devices = materialize_fleet(fleet, self._catalog, self._signal_registry)
        compiled_faults = [self._fault_registry.compile(spec) for spec in scenario.faults]
        return devices, compiled_faults

    def _encode_emission(self, emission: ScheduledEmission) -> ScheduledEmission:
        base_data = {k: v for k, v in emission.payload.items() if k in _CANONICAL_FIELDS}
        extra_data = {k: v for k, v in emission.payload.items() if k not in _CANONICAL_FIELDS}
        if _REQUIRED_CANONICAL_FIELDS.issubset(base_data):
            faulted_reading = TelemetryReading.model_construct(**base_data)
            encoded_payload = dict(self._encoder.encode(faulted_reading))
            encoded_payload.update(extra_data)
        else:
            encoded_payload = dict(emission.payload)
        return emission.model_copy(update={"payload": encoded_payload})

    def stream(
        self,
        fleet: FleetSpec,
        scenario: ScenarioSpec,
        run_id: str = "run-01",
        origin_utc: datetime | None = None,
    ) -> Iterator[ScheduledEmission]:
        devices, compiled_faults = self._compile_run(fleet, scenario)
        return self._iterate_emissions(
            run_id=run_id,
            devices=devices,
            compiled_faults=compiled_faults,
            scenario=scenario,
            origin_utc=origin_utc,
        )

    def stream_by_id(
        self,
        fleet_id: str,
        scenario_id: str,
        run_id: str = "run-01",
        seed: int | None = None,
        time_scale: float | None = None,
        origin_utc: datetime | None = None,
    ) -> Iterator[ScheduledEmission]:
        fleet = self._catalog.get_fleet(fleet_id)
        scenario = self._catalog.get_scenario(scenario_id)
        updates = {k: v for k, v in (("seed", seed), ("time_scale", time_scale)) if v is not None}
        if updates:
            scenario = ScenarioSpec.model_validate(scenario.model_dump() | updates)
        return self.stream(
            fleet=fleet,
            scenario=scenario,
            run_id=run_id,
            origin_utc=origin_utc,
        )

    def run_paced(
        self,
        fleet: FleetSpec,
        scenario: ScenarioSpec,
        sink: TelemetrySink,
        run_id: str = "run-01",
        origin_utc: datetime | None = None,
        stop_event: threading.Event | None = None,
    ) -> int:
        effective_origin = origin_utc or scenario.start_time_utc or datetime.now(timezone.utc)
        clock = VirtualClock(origin_utc=effective_origin, time_scale=scenario.time_scale)
        count = 0
        for emission in self.stream(
            fleet=fleet,
            scenario=scenario,
            run_id=run_id,
            origin_utc=effective_origin,
        ):
            if not clock.sleep_until(emission.emit_at_seconds, stop_event=stop_event):
                break
            sink.emit(emission)
            count += 1
        return count

    def _iterate_emissions(
        self,
        run_id: str,
        devices: list[SimulatedDevice],
        compiled_faults: list[CompiledFault],
        scenario: ScenarioSpec,
        origin_utc: datetime | None,
    ) -> Iterator[ScheduledEmission]:
        effective_origin = origin_utc or scenario.start_time_utc or datetime.now(timezone.utc)
        clock = VirtualClock(origin_utc=effective_origin, time_scale=scenario.time_scale)

        channel_rngs: dict[tuple[str, str], random.Random] = {}
        previous_values: dict[tuple[str, str], Any] = {}
        fault_rngs: dict[tuple[int, str, str], random.Random] = {}
        tick_heap: list[_TickItem] = []
        delayed_heap: list[_DelayedItem] = []
        delay_counter = 0

        for device in devices:
            for channel in device.channels:
                key = (device.device_id, channel.spec.name)
                channel_rngs[key] = derive_child_rng(
                    scenario.seed,
                    "channel",
                    device.device_id,
                    channel.spec.name,
                )
                previous_values[key] = None
                tick_heap.append(
                    _TickItem(
                        elapsed_seconds=0.0,
                        device_id=device.device_id,
                        channel_name=channel.spec.name,
                        sequence=1,
                        device=device,
                        channel=channel,
                    )
                )
        heapq.heapify(tick_heap)

        use_custom_encoder = type(self._encoder) is not CanonicalPayloadEncoder

        while tick_heap:
            next_tick = tick_heap[0]
            if next_tick.elapsed_seconds > scenario.duration_seconds:
                break

            while delayed_heap and delayed_heap[0].emit_at_seconds <= next_tick.elapsed_seconds:
                yield heapq.heappop(delayed_heap).emission

            tick = heapq.heappop(tick_heap)
            key = (tick.device_id, tick.channel_name)
            context = TickContext(
                run_id=run_id,
                device_id=tick.device_id,
                profile_id=tick.device.profile_id,
                channel=tick.channel_name,
                elapsed_seconds=tick.elapsed_seconds,
                sequence=tick.sequence,
                previous_value=previous_values[key],
                precision=tick.channel.spec.precision,
                metadata=dict(tick.device.metadata),
            )

            raw_sample = tick.channel.generator.sample(context, channel_rngs[key])
            if isinstance(raw_sample, float) and tick.channel.spec.precision is not None:
                sampled_value: Any = round(raw_sample, tick.channel.spec.precision)
            else:
                sampled_value = raw_sample

            reading = TelemetryReading(
                event_id=deterministic_event_id(
                    run_id=run_id,
                    device_id=tick.device_id,
                    channel=tick.channel_name,
                    sequence=tick.sequence,
                ),
                device_id=tick.device_id,
                channel=tick.channel_name,
                value=sampled_value,
                unit=tick.channel.spec.unit,
                timestamp=clock.timestamp_at(tick.elapsed_seconds),
                metadata={
                    **tick.device.metadata,
                    "profile_id": tick.device.profile_id,
                    "sequence": tick.sequence,
                },
            )

            emissions = [
                ScheduledEmission(
                    emit_at_seconds=tick.elapsed_seconds,
                    device_id=tick.device_id,
                    channel=tick.channel_name,
                    sequence=tick.sequence,
                    payload=reading.model_dump(mode="json"),
                )
            ]

            for fault_index, compiled in enumerate(compiled_faults):
                if compiled.matches(context):
                    rng_key = (fault_index, tick.device_id, tick.channel_name)
                    if rng_key not in fault_rngs:
                        fault_rngs[rng_key] = derive_child_rng(
                            scenario.seed,
                            "fault",
                            fault_index,
                            compiled.spec.kind,
                            tick.device_id,
                            tick.channel_name,
                        )
                    emissions = compiled.injector.apply(emissions, context, fault_rngs[rng_key])
                    if not emissions:
                        break

            if emissions:
                post_value = emissions[0].payload.get("value")
                if not _is_numeric(sampled_value) or _is_numeric(post_value):
                    previous_values[key] = post_value

            if use_custom_encoder:
                emissions = [self._encode_emission(emission) for emission in emissions]

            for emission in emissions:
                if emission.emit_at_seconds > tick.elapsed_seconds:
                    delay_counter += 1
                    heapq.heappush(
                        delayed_heap,
                        _DelayedItem(
                            emit_at_seconds=emission.emit_at_seconds,
                            device_id=emission.device_id,
                            channel_name=emission.channel,
                            sequence=emission.sequence,
                            order_index=delay_counter,
                            emission=emission,
                        ),
                    )
                else:
                    yield emission

            next_elapsed = round(
                tick.sequence * tick.channel.spec.sampling_interval_seconds,
                6,
            )
            if next_elapsed <= scenario.duration_seconds:
                heapq.heappush(
                    tick_heap,
                    _TickItem(
                        elapsed_seconds=next_elapsed,
                        device_id=tick.device_id,
                        channel_name=tick.channel_name,
                        sequence=tick.sequence + 1,
                        device=tick.device,
                        channel=tick.channel,
                    ),
                )

        while delayed_heap:
            yield heapq.heappop(delayed_heap).emission
