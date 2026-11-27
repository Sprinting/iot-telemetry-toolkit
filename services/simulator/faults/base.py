from __future__ import annotations

import random
from typing import Any, Callable, Protocol

from pydantic import BaseModel, ConfigDict

from telemetry_core.config.models import FaultSpec
from telemetry_core.contracts.telemetry import ScheduledEmission, TickContext


class FaultInjector(Protocol):
    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]: ...


FaultFactory = Callable[[FaultSpec], FaultInjector]


class CompiledFault(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    spec: FaultSpec
    injector: Any

    def matches(self, context: TickContext) -> bool:
        start, end, elapsed = (
            self.spec.start_offset_seconds,
            self.spec.end_offset_seconds,
            context.elapsed_seconds,
        )
        in_window = (elapsed == start) if start == end else (start <= elapsed < end)
        return (
            in_window
            and self.spec.device_id in (None, context.device_id)
            and self.spec.channel in (None, context.channel)
        )


class FaultRegistry:
    def __init__(self) -> None:
        self._factories: dict[str, FaultFactory] = {}

    def register(self, kind: str, factory: FaultFactory) -> None:
        self._factories[kind] = factory

    def compile(self, spec: FaultSpec) -> CompiledFault:
        if spec.kind not in self._factories:
            raise KeyError(f"Unknown fault kind: {spec.kind}")
        injector = self._factories[spec.kind](spec)
        return CompiledFault(spec=spec, injector=injector)

    def registered_kinds(self) -> list[str]:
        return sorted(self._factories.keys())
