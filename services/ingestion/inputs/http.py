from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Body, Query, status

from ingestion.api.broker import EventBroker
from ingestion.api.schemas import IngestResponse
from ingestion.clock import IngestionClock, SystemClock
from ingestion.processor import IngestionProcessor


def create_http_input_router(
    processor: IngestionProcessor,
    broker: EventBroker | None = None,
    clock: IngestionClock | None = None,
) -> APIRouter:
    router = APIRouter()
    active_clock = clock or SystemClock()

    @router.post("/v1/telemetry", response_model=IngestResponse, status_code=status.HTTP_202_ACCEPTED)
    def ingest_telemetry(
        payload: dict[str, Any] = Body(...),
        source_id: str | None = Query(default=None),
    ) -> IngestResponse:
        result = processor.process_with_alerts(
            raw_payload=payload,
            source_id=source_id,
            received_at=active_clock.now(),
        )
        if broker is not None:
            for outcome in result.outcomes:
                broker.publish("telemetry", outcome.model_dump(mode="json"))
            for alert in result.alerts:
                broker.publish("alert", alert.model_dump(mode="json"))
        return IngestResponse(accepted=len(result.outcomes), outcomes=result.outcomes)

    return router
