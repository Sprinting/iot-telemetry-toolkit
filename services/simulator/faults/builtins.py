from __future__ import annotations

import copy
import random
from typing import Any, ClassVar, Generic, Self, TypeVar

from pydantic import BaseModel, ConfigDict, Field

from simulator.faults.base import FaultFactory, FaultRegistry
from telemetry_core.config.models import FaultSpec
from telemetry_core.contracts.telemetry import ScheduledEmission, TickContext

P = TypeVar("P", bound=BaseModel)


class _StrictParams(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ExcursionParams(_StrictParams):
    delta: float


class SpikeParams(_StrictParams):
    delta: float
    single_shot: bool = True
    probability: float = Field(default=1.0, gt=0.0, le=1.0)


class DriftParams(_StrictParams):
    rate_per_second: float


class DuplicateBurstParams(_StrictParams):
    duplicate_count: int = Field(default=2, ge=2)


class OutOfOrderParams(_StrictParams):
    delay_seconds: float = Field(gt=0.0)


class MalformedPayloadParams(_StrictParams):
    corrupt_field: str = Field(default="value", min_length=1)
    corrupt_value: Any = "NaN"


def _is_numeric(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _apply_precision(value: float, precision: int | None) -> float:
    return round(value, precision) if precision is not None else value


def _replace_payload_field(
    emission: ScheduledEmission,
    field_name: str,
    new_value: Any,
) -> ScheduledEmission:
    return emission.model_copy(update={"payload": {**emission.payload, field_name: new_value}})


def _shift_numeric_values(
    emissions: list[ScheduledEmission],
    delta: float,
    precision: int | None,
) -> tuple[list[ScheduledEmission], bool]:
    applied = False
    result: list[ScheduledEmission] = []
    for item in emissions:
        current = item.payload.get("value")
        if _is_numeric(current):
            applied = True
            updated = _apply_precision(float(current) + delta, precision)
            result.append(_replace_payload_field(item, "value", updated))
        else:
            result.append(item)
    return result, applied


class _ParamFault(Generic[P]):
    params_model: ClassVar[type[Any]]

    def __init__(self, params: P) -> None:
        self._params = params

    @classmethod
    def from_spec(cls, spec: FaultSpec) -> Self:
        return cls(cls.params_model(**spec.params))


class ExcursionFault(_ParamFault[ExcursionParams]):
    params_model = ExcursionParams

    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]:
        shifted, _ = _shift_numeric_values(emissions, self._params.delta, context.precision)
        return shifted


class SpikeFault(_ParamFault[SpikeParams]):
    params_model = SpikeParams

    def __init__(self, params: SpikeParams) -> None:
        super().__init__(params)
        self._fired: set[tuple[str, str]] = set()

    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]:
        key = (context.device_id, context.channel)
        if self._params.single_shot and key in self._fired:
            return emissions
        if self._params.probability < 1.0 and rng.random() >= self._params.probability:
            return emissions

        shifted, applied = _shift_numeric_values(emissions, self._params.delta, context.precision)
        if applied and self._params.single_shot:
            self._fired.add(key)
        return shifted


class DriftFault:
    def __init__(self, params: DriftParams, start_offset_seconds: float) -> None:
        self._params = params
        self._start_offset_seconds = start_offset_seconds

    @classmethod
    def from_spec(cls, spec: FaultSpec) -> DriftFault:
        return cls(DriftParams(**spec.params), start_offset_seconds=spec.start_offset_seconds)

    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]:
        offset = self._params.rate_per_second * (context.elapsed_seconds - self._start_offset_seconds)
        shifted, _ = _shift_numeric_values(emissions, offset, context.precision)
        return shifted


class DropoutFault:
    @classmethod
    def from_spec(cls, spec: FaultSpec) -> DropoutFault:
        return cls()

    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]:
        return []


class DuplicateBurstFault(_ParamFault[DuplicateBurstParams]):
    params_model = DuplicateBurstParams

    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]:
        return [
            item.model_copy(update={"payload": copy.deepcopy(item.payload)})
            for item in emissions
            for _ in range(self._params.duplicate_count)
        ]


class OutOfOrderFault(_ParamFault[OutOfOrderParams]):
    params_model = OutOfOrderParams

    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]:
        return [
            item.model_copy(
                update={"emit_at_seconds": round(item.emit_at_seconds + self._params.delay_seconds, 6)}
            )
            for item in emissions
        ]


class MalformedPayloadFault(_ParamFault[MalformedPayloadParams]):
    params_model = MalformedPayloadParams

    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]:
        return [
            _replace_payload_field(item, self._params.corrupt_field, self._params.corrupt_value)
            for item in emissions
        ]


class StuckSensorFault:
    def __init__(self) -> None:
        self._frozen_values: dict[tuple[str, str], Any] = {}

    @classmethod
    def from_spec(cls, spec: FaultSpec) -> StuckSensorFault:
        return cls()

    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]:
        key = (context.device_id, context.channel)
        if key not in self._frozen_values:
            if context.previous_value is not None:
                self._frozen_values[key] = context.previous_value
            elif emissions:
                self._frozen_values[key] = emissions[0].payload.get("value")
        frozen = self._frozen_values.get(key)
        return [_replace_payload_field(item, "value", frozen) for item in emissions]


def default_fault_registry() -> FaultRegistry:
    registry = FaultRegistry()
    builtins: dict[str, FaultFactory] = {
        "excursion": ExcursionFault.from_spec,
        "spike": SpikeFault.from_spec,
        "drift": DriftFault.from_spec,
        "dropout": DropoutFault.from_spec,
        "duplicate_burst": DuplicateBurstFault.from_spec,
        "out_of_order": OutOfOrderFault.from_spec,
        "malformed_payload": MalformedPayloadFault.from_spec,
        "stuck_sensor": StuckSensorFault.from_spec,
    }
    for kind, factory in builtins.items():
        registry.register(kind, factory)
    return registry
