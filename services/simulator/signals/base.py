from __future__ import annotations

import random
from typing import Any, Callable, Protocol

from telemetry_core.config.models import SignalSpec
from telemetry_core.contracts.telemetry import TickContext


class SignalGenerator(Protocol):
    def sample(self, context: TickContext, rng: random.Random) -> Any: ...


SignalFactory = Callable[[dict[str, Any]], SignalGenerator]


class SignalRegistry:
    def __init__(self) -> None:
        self._factories: dict[str, SignalFactory] = {}

    def register(self, kind: str, factory: SignalFactory) -> None:
        self._factories[kind] = factory

    def build(self, spec: SignalSpec) -> SignalGenerator:
        if spec.kind not in self._factories:
            raise KeyError(f"Unknown signal kind: {spec.kind}")
        return self._factories[spec.kind](spec.params)

    def registered_kinds(self) -> list[str]:
        return sorted(self._factories.keys())
