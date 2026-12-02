from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone

from pydantic import BaseModel, Field, PrivateAttr, field_validator


class VirtualClock(BaseModel):
    origin_utc: datetime
    time_scale: float = Field(default=1.0, gt=0.0)
    elapsed_seconds: float = Field(default=0.0, ge=0.0)
    _wall_origin: float | None = PrivateAttr(default=None)

    @field_validator("origin_utc")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def timestamp_at(self, offset_seconds: float) -> str:
        moment = self.origin_utc + timedelta(seconds=offset_seconds)
        return moment.isoformat().replace("+00:00", "Z")

    def sleep_until(
        self,
        target_seconds: float,
        stop_event: threading.Event | None = None,
    ) -> bool:
        if stop_event is not None and stop_event.is_set():
            return False
        now = time.monotonic()
        if self._wall_origin is None:
            self._wall_origin = now - (self.elapsed_seconds / self.time_scale)
        target_wall = self._wall_origin + (target_seconds / self.time_scale)
        remaining = target_wall - now
        if remaining > 0.0:
            if stop_event is not None:
                if stop_event.wait(timeout=remaining):
                    return False
            else:
                time.sleep(remaining)
        self.elapsed_seconds = max(self.elapsed_seconds, target_seconds)
        return True
