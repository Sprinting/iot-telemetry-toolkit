from __future__ import annotations

import json
from pathlib import Path
from typing import Any, TypeVar

import yaml
from pydantic import BaseModel, ConfigDict, ValidationError

from telemetry_core.config.models import (
    AssertionSpec,
    DeviceProfile,
    FleetSpec,
    PolicySpec,
    ScenarioSpec,
    SourceMappingSpec,
    UnitRegistryConfig,
)

_CONFIG_SUFFIXES = (".yaml", ".yml", ".json")
M = TypeVar("M", bound=BaseModel)


class ConfigValidationError(ValueError):
    def __init__(self, path: Path, errors: list[dict[str, Any]]) -> None:
        self.path = path
        self.errors = errors
        details = "; ".join(
            f"{'.'.join(str(part) for part in err.get('loc', ())) or '<root>'}: {err.get('msg', 'invalid value')}"
            for err in errors
        )
        super().__init__(f"Invalid configuration in {path}: {details}")


def load_structured_file(path: Path) -> dict[str, Any]:
    raw_text = path.read_text(encoding="utf-8")
    suffix = path.suffix.lower()
    try:
        if suffix == ".json":
            parsed = json.loads(raw_text)
        elif suffix in {".yaml", ".yml"}:
            parsed = yaml.safe_load(raw_text)
        else:
            raise ValueError(f"Unsupported config format in {path}: {path.suffix}")
    except (json.JSONDecodeError, yaml.YAMLError) as exc:
        raise ValueError(f"Failed to parse configuration file {path}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"Config root must be a mapping: {path}")
    return parsed


def _load_model(path: Path, model_cls: type[M]) -> M:
    data = load_structured_file(path)
    try:
        return model_cls(**data)
    except ValidationError as exc:
        raise ConfigValidationError(path, exc.errors()) from exc


def load_device_profile(path: Path) -> DeviceProfile:
    return _load_model(path, DeviceProfile)


def load_fleet_spec(path: Path) -> FleetSpec:
    return _load_model(path, FleetSpec)


def load_scenario_spec(path: Path) -> ScenarioSpec:
    return _load_model(path, ScenarioSpec)


def load_source_spec(path: Path) -> SourceMappingSpec:
    return _load_model(path, SourceMappingSpec)


def load_policy_spec(path: Path) -> PolicySpec:
    return _load_model(path, PolicySpec)


def load_unit_registry(path: Path) -> UnitRegistryConfig:
    return _load_model(path, UnitRegistryConfig)


def load_assertion_spec(path: Path) -> AssertionSpec:
    return _load_model(path, AssertionSpec)


class ConfigCatalog(BaseModel):
    model_config = ConfigDict(frozen=True)

    config_root: Path

    def _resolve_file(self, category: str, identifier: str) -> Path:
        folder = (self.config_root / category).resolve()
        for suffix in _CONFIG_SUFFIXES:
            candidate = (folder / f"{identifier}{suffix}").resolve()
            if not candidate.is_relative_to(folder):
                raise ValueError(f"Invalid config identifier: {identifier}")
            if candidate.is_file():
                return candidate
        raise FileNotFoundError(f"Config '{identifier}' not found under {folder}")

    def _list_identifiers(self, category: str) -> list[str]:
        folder = self.config_root / category
        if not folder.is_dir():
            return []
        stems = {
            path.stem
            for path in folder.iterdir()
            if path.is_file() and path.suffix.lower() in _CONFIG_SUFFIXES
        }
        return sorted(stems)

    def get_profile(self, profile_id: str) -> DeviceProfile:
        return load_device_profile(self._resolve_file("profiles", profile_id))

    def get_fleet(self, fleet_id: str) -> FleetSpec:
        return load_fleet_spec(self._resolve_file("fleets", fleet_id))

    def get_scenario(self, scenario_id: str) -> ScenarioSpec:
        return load_scenario_spec(self._resolve_file("scenarios", scenario_id))

    def get_source(self, source_id: str) -> SourceMappingSpec:
        return load_source_spec(self._resolve_file("sources", source_id))

    def get_policy(self, policy_id: str) -> PolicySpec:
        return load_policy_spec(self._resolve_file("policies", policy_id))

    def get_unit_registry(self, registry_id: str = "units") -> UnitRegistryConfig:
        return load_unit_registry(self._resolve_file("policies", registry_id))

    def get_assertion(self, assertion_id: str) -> AssertionSpec:
        return load_assertion_spec(self._resolve_file("assertions", assertion_id))

    def list_profiles(self) -> list[str]:
        return self._list_identifiers("profiles")

    def list_fleets(self) -> list[str]:
        return self._list_identifiers("fleets")

    def list_scenarios(self) -> list[str]:
        return self._list_identifiers("scenarios")

    def list_sources(self) -> list[str]:
        return self._list_identifiers("sources")

    def list_policies(self) -> list[str]:
        return self._list_identifiers("policies")

    def list_assertions(self) -> list[str]:
        return self._list_identifiers("assertions")
