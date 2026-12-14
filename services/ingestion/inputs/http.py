from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Body, Header, Query, status

from ingestion.api.broker import EventBroker
from ingestion.api.schemas import IngestResponse
from ingestion.clock import IngestionClock, SystemClock
from ingestion.processor import IngestionProcessor
from telemetry_core.contracts.outcomes import AlertEvent, IngestionOutcome


def create_http_input_router(
    processor: IngestionProcessor,
    broker: EventBroker | None = None,
    clock: IngestionClock | None = None,
) -> APIRouter:
    router = APIRouter()
    active_clock = clock or SystemClock()

    @router.post("/v1/telemetry", response_model=IngestResponse, status_code=status.HTTP_202_ACCEPTED)
    def ingest_telemetry(
        payload: dict[str, Any] | list[Any] = Body(...),
        source_id: str | None = Query(default=None),
        x_source_id: str | None = Header(default=None, alias="X-Source-Id"),
    ) -> IngestResponse:
        resolved_source = source_id if source_id is not None else x_source_id
        items = payload if isinstance(payload, list) else [payload]
        received_at = active_clock.now()
        outcomes: list[IngestionOutcome] = []
        alerts: list[AlertEvent] = []
        for item in items:
            result = processor.process_with_alerts(
                raw_payload=item,
                source_id=resolved_source,
                received_at=received_at,
            )
            outcomes.extend(result.outcomes)
            alerts.extend(result.alerts)
        if broker is not None:
            for outcome in outcomes:
                broker.publish("telemetry", outcome.model_dump(mode="json"))
            for alert in alerts:
                broker.publish("alert", alert.model_dump(mode="json"))
        return IngestResponse(
            accepted=sum(1 for item in outcomes if item.status == "accepted"),
            duplicates=sum(1 for item in outcomes if item.status == "duplicate"),
            conflicts=sum(1 for item in outcomes if item.status == "conflict"),
            rejected=sum(1 for item in outcomes if item.status == "rejected"),
            outcomes=outcomes,
            alerts=alerts,
        )

    return router
