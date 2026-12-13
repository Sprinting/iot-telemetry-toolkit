from __future__ import annotations

import asyncio
import json
import threading
from typing import Any


class EventBroker:
    def __init__(self, max_queue_size: int = 256) -> None:
        self._max_queue_size = max_queue_size
        self._lock = threading.Lock()
        self._subscribers: list[tuple[asyncio.AbstractEventLoop, asyncio.Queue[tuple[str, dict[str, Any]] | None]]] = []

    def subscribe(
        self,
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> tuple[asyncio.AbstractEventLoop, asyncio.Queue[tuple[str, dict[str, Any]] | None]]:
        target_loop = loop or asyncio.get_running_loop()
        queue: asyncio.Queue[tuple[str, dict[str, Any]] | None] = asyncio.Queue(maxsize=self._max_queue_size)
        entry = (target_loop, queue)
        with self._lock:
            self._subscribers.append(entry)
        return entry

    def unsubscribe(
        self,
        entry: tuple[asyncio.AbstractEventLoop, asyncio.Queue[tuple[str, dict[str, Any]] | None]],
    ) -> None:
        with self._lock:
            if entry in self._subscribers:
                self._subscribers.remove(entry)

    def publish(self, event_type: str, payload: dict[str, Any]) -> None:
        with self._lock:
            targets = list(self._subscribers)
        for loop, queue in targets:
            if loop.is_closed():
                continue
            loop.call_soon_threadsafe(self._enqueue_nowait, queue, (event_type, payload))

    def close(self) -> None:
        with self._lock:
            targets = list(self._subscribers)
            self._subscribers.clear()
        for loop, queue in targets:
            if loop.is_closed():
                continue
            loop.call_soon_threadsafe(self._enqueue_nowait, queue, None)

    @staticmethod
    def _enqueue_nowait(
        queue: asyncio.Queue[tuple[str, dict[str, Any]] | None],
        item: tuple[str, dict[str, Any]] | None,
    ) -> None:
        if queue.full():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            queue.put_nowait(item)
        except asyncio.QueueFull:
            pass

    @staticmethod
    def format_sse(event_type: str, payload: dict[str, Any]) -> str:
        return f"event: {event_type}\ndata: {json.dumps(payload)}\n\n"
