from __future__ import annotations

from typing import Self

import httpx

from telemetry_core.contracts.telemetry import ScheduledEmission


class HttpSink:
    def __init__(
        self,
        endpoint_url: str,
        timeout_seconds: float = 5.0,
        headers: dict[str, str] | None = None,
        max_retries: int = 0,
        client: httpx.Client | None = None,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        self._endpoint_url = endpoint_url
        self._headers = dict(headers) if headers else None
        self._max_retries = max_retries
        self._owns_client = client is None
        self._client = client or httpx.Client(timeout=timeout_seconds)

    def emit(self, emission: ScheduledEmission) -> None:
        last_error: Exception | None = None
        for _ in range(self._max_retries + 1):
            try:
                response = self._client.post(
                    self._endpoint_url,
                    json=emission.payload,
                    headers=self._headers,
                )
                response.raise_for_status()
                return
            except httpx.HTTPError as exc:
                last_error = exc
        assert last_error is not None
        raise last_error

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
