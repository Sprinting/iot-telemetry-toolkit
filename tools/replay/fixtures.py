from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field


class FixtureEntry(BaseModel):
    payload: Any
    offset_seconds: float = Field(default=0.0, ge=0.0)
    source_id: str | None = None
    topic: str | None = None
    retain: bool = False


def _coerce_entry(raw: Any) -> FixtureEntry:
    if isinstance(raw, dict) and "payload" in raw:
        return FixtureEntry.model_validate(raw)
    return FixtureEntry(payload=raw)


def load_fixture(path: Path) -> list[FixtureEntry]:
    raw_text = path.read_text(encoding="utf-8")
    suffix = path.suffix.lower()
    if suffix == ".jsonl":
        entries: list[FixtureEntry] = []
        for idx, line in enumerate(raw_text.splitlines(), 1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Failed to parse JSONL line {idx} in {path}: {exc}") from exc
            entries.append(_coerce_entry(parsed))
        return entries

    if suffix == ".json":
        try:
            parsed = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Failed to parse JSON fixture {path}: {exc}") from exc
    elif suffix in {".yaml", ".yml"}:
        try:
            parsed = yaml.safe_load(raw_text)
        except yaml.YAMLError as exc:
            raise ValueError(f"Failed to parse YAML fixture {path}: {exc}") from exc
    else:
        raise ValueError(f"Unsupported fixture format in {path}: {path.suffix}")

    if isinstance(parsed, dict) and "events" in parsed and isinstance(parsed["events"], list):
        items = parsed["events"]
    elif isinstance(parsed, list):
        items = parsed
    else:
        items = [parsed]
    return [_coerce_entry(item) for item in items]
