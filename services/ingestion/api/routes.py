from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse

from ingestion.api.broker import EventBroker, format_sse_event
from ingestion.api.schemas import (
    AlertsResponse,
    DevicesResponse,
    HealthResponse,
    ReadingsResponse,
)
from ingestion.processor import IngestionProcessor


def create_api_router(
    processor: IngestionProcessor,
    broker: EventBroker,
    policy_id: str,
    fleet_id: str | None = None,
) -> APIRouter:
    router = APIRouter()

    @router.get("/health", response_model=HealthResponse)
    def health() -> HealthResponse:
        devices = processor.list_device_status()
        return HealthResponse(
            status="ok",
            policy_id=policy_id,
            fleet_id=fleet_id,
            devices_tracked=len(devices),
        )

    @router.get("/v1/readings", response_model=ReadingsResponse)
    def list_readings(
        device_id: str | None = Query(default=None),
        channel: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> ReadingsResponse:
        items = processor.list_readings(device_id=device_id, channel=channel, limit=limit)
        return ReadingsResponse(count=len(items), items=items)

    @router.get("/v1/devices", response_model=DevicesResponse)
    def list_devices() -> DevicesResponse:
        items = processor.list_device_status()
        return DevicesResponse(count=len(items), items=items)

    @router.get("/v1/alerts", response_model=AlertsResponse)
    def list_alerts(
        device_id: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> AlertsResponse:
        items = processor.list_alerts(device_id=device_id, limit=limit)
        return AlertsResponse(count=len(items), items=items)

    @router.get("/v1/stream")
    async def stream_events() -> StreamingResponse:
        queue = broker.subscribe()

        async def event_generator() -> AsyncIterator[str]:
            try:
                while True:
                    try:
                        event_type, data = await asyncio.to_thread(queue.get, True, 15.0)
                        yield format_sse_event(event_type, data)
                    except Exception:
                        yield ": keepalive\n\n"
            finally:
                broker.unsubscribe(queue)

        return StreamingResponse(event_generator(), media_type="text/event-stream")

    return router
