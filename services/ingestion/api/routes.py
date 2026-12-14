from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import AsyncIterator

from fastapi import APIRouter, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse

from ingestion.api.broker import EventBroker
from ingestion.api.schemas import (
    ChannelMetadata,
    ClockUpdateRequest,
    ClockUpdateResponse,
    DeviceStatusResponse,
    ProfileMetadataResponse,
)
from ingestion.clock import IngestionClock, ManualClock
from ingestion.processor import IngestionProcessor
from telemetry_core.contracts.outcomes import AlertEvent, ChannelLiveness, IngestionOutcome


def create_api_router(
    processor: IngestionProcessor,
    broker: EventBroker | None = None,
    clock: IngestionClock | None = None,
    enable_test_clock: bool = False,
) -> APIRouter:
    router = APIRouter()

    @router.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @router.get("/v1/profiles", response_model=list[ProfileMetadataResponse])
    def list_profiles() -> list[ProfileMetadataResponse]:
        return [
            ProfileMetadataResponse(
                profile_id=profile.profile_id,
                version=profile.version,
                channels=[
                    ChannelMetadata(
                        name=ch.name,
                        value_type=ch.value_type,
                        unit=ch.unit,
                        valid_min=ch.valid_min,
                        valid_max=ch.valid_max,
                        allowed_values=ch.allowed_values,
                    )
                    for ch in profile.channels
                ],
            )
            for _, profile in sorted(processor.profiles.items())
        ]

    @router.get("/v1/readings", response_model=list[IngestionOutcome])
    def list_readings(
        device_id: str | None = Query(default=None),
        channel: str | None = Query(default=None),
        status: str | None = Query(default=None),
        limit: int = Query(default=500, ge=1, le=5000),
        newest_first: bool = Query(default=False),
    ) -> list[IngestionOutcome]:
        return processor.get_outcomes(
            device_id=device_id,
            channel=channel,
            status=status,
            limit=limit,
            newest_first=newest_first,
        )

    @router.get("/v1/devices", response_model=list[DeviceStatusResponse])
    def list_devices(
        device_id: str | None = Query(default=None),
    ) -> list[DeviceStatusResponse]:
        grouped: dict[str, list[ChannelLiveness]] = defaultdict(list)
        for item in processor.get_liveness(device_id=device_id):
            grouped[item.device_id].append(item)
        return [
            DeviceStatusResponse(device_id=dev_id, channels=channels)
            for dev_id, channels in sorted(grouped.items())
        ]

    @router.get("/v1/alerts", response_model=list[AlertEvent])
    def list_alerts(
        device_id: str | None = Query(default=None),
        channel: str | None = Query(default=None),
        limit: int = Query(default=500, ge=1, le=5000),
        newest_first: bool = Query(default=False),
    ) -> list[AlertEvent]:
        return processor.get_alerts(
            device_id=device_id,
            channel=channel,
            limit=limit,
            newest_first=newest_first,
        )

    @router.get("/v1/stream")
    async def stream_events(
        request: Request,
        max_events: int | None = Query(default=None, ge=1),
    ) -> StreamingResponse:
        active_broker = broker or EventBroker()

        async def event_generator() -> AsyncIterator[str]:
            entry = active_broker.subscribe()
            _, queue = entry
            emitted = 0
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        item = await asyncio.wait_for(queue.get(), timeout=15.0)
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
                        continue
                    if item is None:
                        break
                    event_type, payload = item
                    yield EventBroker.format_sse(event_type, payload)
                    emitted += 1
                    if max_events is not None and emitted >= max_events:
                        break
            finally:
                active_broker.unsubscribe(entry)

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive"},
        )

    if enable_test_clock:
        @router.post("/v1/admin/clock", response_model=ClockUpdateResponse)
        def update_clock(body: ClockUpdateRequest) -> ClockUpdateResponse:
            if not isinstance(clock, ManualClock):
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="manual clock is not active",
                )
            if body.now is not None:
                current = clock.set(body.now)
            elif body.advance_seconds is not None:
                current = clock.advance(body.advance_seconds)
            else:
                current = clock.now()
            alerts: list[AlertEvent] = []
            if body.run_staleness_check:
                alerts = processor.check_staleness(now=current)
                if broker is not None:
                    for alert in alerts:
                        broker.publish("alert", alert.model_dump(mode="json"))
            return ClockUpdateResponse(now=current, alerts=alerts)

    return router
