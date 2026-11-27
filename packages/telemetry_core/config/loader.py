from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict

from telemetry_core.config.models import DeviceProfile, FleetSpec, ScenarioSpec

_CONFIG_SUFFIXES = (".yaml", ".yml", ".json")


def load_structured_file(path: Path) -> dict[str, Any]:
    raw_text = path.read_text(encoding="utf-8")
    suffix = path.suffix.lower()
    if suffix == ".json":
        parsed = json.loads(raw_text)
    elif suffix in {".yaml", ".yml"}:
        parsed = yaml.safe_load(raw_text)
    else:
        raise ValueError(f"Unsupported config format: {path.suffix}")
    if not isinstance(parsed, dict):
        raise ValueError(f"Config root must be a mapping: {path}")
    return parsed


def load_device_profile(path: Path) -> DeviceProfile:
    return DeviceProfile(**load_structured_file(path))


def load_fleet_spec(path: Path) -> FleetSpec:
    return FleetSpec(**load_structured_file(path))


def load_scenario_spec(path: Path) -> ScenarioSpec:
    return ScenarioSpec(**load_structured_file(path))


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

    def list_profiles(self) -> list[str]:
        return self._list_identifiers("profiles")

    def list_fleets(self) -> list[str]:
        return self._list_identifiers("fleets")

    def list_scenarios(self) -> list[str]:
        return self._list_identifiers("scenarios")
