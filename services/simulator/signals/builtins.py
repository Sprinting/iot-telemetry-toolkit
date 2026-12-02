from __future__ import annotations

import math
import random
from typing import Any, ClassVar, Generic, Literal, Self, TypeVar

from pydantic import BaseModel, ConfigDict, Field, field_validator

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


class BooleanStateParams(_StrictParams):
    initial: bool = False
    toggle_every_seconds: float | None = Field(default=None, gt=0.0)
    flip_probability: float = Field(default=0.0, ge=0.0, le=1.0)


class EnumStateParams(_StrictParams):
    values: list[str] = Field(min_length=1)
    mode: Literal["cycle", "random"] = "cycle"
    change_probability: float = Field(default=1.0, ge=0.0, le=1.0)

    @field_validator("values")
    @classmethod
    def validate_values(cls, items: list[str]) -> list[str]:
        if any(not item for item in items):
            raise ValueError("values entries must be non-empty")
        return items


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


class BooleanStateSignal(_ParamSignal[BooleanStateParams]):
    params_model = BooleanStateParams

    def __init__(self, params: BooleanStateParams) -> None:
        super().__init__(params)
        self._current = params.initial

    def sample(self, context: TickContext, rng: random.Random) -> bool:
        if self._params.toggle_every_seconds is not None:
            toggles = int(context.elapsed_seconds // self._params.toggle_every_seconds)
            state = self._params.initial ^ (toggles % 2 == 1)
            if self._params.flip_probability > 0.0 and rng.random() < self._params.flip_probability:
                state = not state
            self._current = state
            return state
        if context.sequence > 1 and self._params.flip_probability > 0.0:
            if rng.random() < self._params.flip_probability:
                self._current = not self._current
        return self._current


class EnumStateSignal(_ParamSignal[EnumStateParams]):
    params_model = EnumStateParams

    def __init__(self, params: EnumStateParams) -> None:
        super().__init__(params)
        self._index = 0
        self._current = params.values[0]

    def sample(self, context: TickContext, rng: random.Random) -> str:
        values = self._params.values
        if context.sequence == 1:
            self._current = rng.choice(values) if self._params.mode == "random" else values[0]
            return self._current
        if self._params.change_probability < 1.0 and rng.random() >= self._params.change_probability:
            return self._current
        if self._params.mode == "random":
            self._current = rng.choice(values)
        else:
            self._index = (self._index + 1) % len(values)
            self._current = values[self._index]
        return self._current


def default_signal_registry() -> SignalRegistry:
    registry = SignalRegistry()
    builtins: dict[str, SignalFactory] = {
        "constant": ConstantSignal.from_params,
        "sine": SineSignal.from_params,
        "random_walk": RandomWalkSignal.from_params,
        "boolean_state": BooleanStateSignal.from_params,
        "enum_state": EnumStateSignal.from_params,
    }
    for kind, factory in builtins.items():
        registry.register(kind, factory)
    return registry
