from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict


class FixtureEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    payload: Any
    source_id: str | None = None
    topic: str | None = None
    retained: bool = False
    advance_clock_seconds: float | None = None


def load_fixture(path: Path) -> list[FixtureEntry]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    items = raw if isinstance(raw, list) else [raw]
    entries: list[FixtureEntry] = []
    for item in items:
        if isinstance(item, dict) and "payload" in item:
            entries.append(FixtureEntry.model_validate(item))
        else:
            entries.append(FixtureEntry(payload=item))
    return entries
