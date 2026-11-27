from __future__ import annotations

import math
import random
from typing import Any, ClassVar, Generic, Self, TypeVar

from pydantic import BaseModel, ConfigDict, Field

from simulator.signals.base import SignalFactory, SignalRegistry
from telemetry_core.contracts.telemetry import TickContext

P = TypeVar("P", bound=BaseModel)


class _StrictParams(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ConstantParams(_StrictParams):
    baseline: float
    noise_sigma: float = Field(default=0.0, ge=0.0)


class SineParams(_StrictParams):
    baseline: float
    amplitude: float = 0.0
    period_seconds: float = Field(default=3600.0, gt=0.0)
    noise_sigma: float = Field(default=0.0, ge=0.0)


class RandomWalkParams(_StrictParams):
    baseline: float
    step_sigma: float = Field(default=0.1, ge=0.0)
    noise_sigma: float = Field(default=0.0, ge=0.0)


def _gaussian_noise(sigma: float, rng: random.Random) -> float:
    return rng.gauss(0.0, sigma) if sigma > 0.0 else 0.0


class _ParamSignal(Generic[P]):
    params_model: ClassVar[type[Any]]

    def __init__(self, params: P) -> None:
        self._params = params

    @classmethod
    def from_params(cls, raw: dict[str, Any]) -> Self:
        return cls(cls.params_model(**raw))


class ConstantSignal(_ParamSignal[ConstantParams]):
    params_model = ConstantParams

    def sample(self, context: TickContext, rng: random.Random) -> float:
        return self._params.baseline + _gaussian_noise(self._params.noise_sigma, rng)


class SineSignal(_ParamSignal[SineParams]):
    params_model = SineParams

    def sample(self, context: TickContext, rng: random.Random) -> float:
        phase = (2.0 * math.pi * context.elapsed_seconds) / self._params.period_seconds
        wave = self._params.amplitude * math.sin(phase)
        return self._params.baseline + wave + _gaussian_noise(self._params.noise_sigma, rng)


class RandomWalkSignal(_ParamSignal[RandomWalkParams]):
    params_model = RandomWalkParams

    def __init__(self, params: RandomWalkParams) -> None:
        super().__init__(params)
        self._current = params.baseline

    def sample(self, context: TickContext, rng: random.Random) -> float:
        if self._params.step_sigma > 0.0:
            self._current += rng.gauss(0.0, self._params.step_sigma)
        return self._current + _gaussian_noise(self._params.noise_sigma, rng)


def default_signal_registry() -> SignalRegistry:
    registry = SignalRegistry()
    builtins: dict[str, SignalFactory] = {
        "constant": ConstantSignal.from_params,
        "sine": SineSignal.from_params,
        "random_walk": RandomWalkSignal.from_params,
    }
    for kind, factory in builtins.items():
        registry.register(kind, factory)
    return registry
