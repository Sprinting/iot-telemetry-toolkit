from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone
from typing import Protocol


def _ensure_utc(moment: datetime) -> datetime:
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


class IngestionClock(Protocol):
    def now(self) -> datetime: ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(timezone.utc)


class ManualClock:
    def __init__(self, initial: datetime | None = None) -> None:
        self._lock = threading.Lock()
        self._current = _ensure_utc(initial) if initial is not None else datetime.now(timezone.utc)

    def now(self) -> datetime:
        with self._lock:
            return self._current

    def set(self, moment: datetime) -> datetime:
        utc_moment = _ensure_utc(moment)
        with self._lock:
            self._current = utc_moment
            return self._current

    def advance(self, seconds: float) -> datetime:
        if seconds < 0.0:
            raise ValueError("seconds must be non-negative")
        with self._lock:
            self._current = self._current + timedelta(seconds=seconds)
            return self._current
