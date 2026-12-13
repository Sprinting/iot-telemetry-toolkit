from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from contextlib import asynccontextmanager
from fastapi import Body, FastAPI, Query, status
from ingestion.inputs.mqtt import MqttTelemetrySubscriber

from ingestion.api.schemas import (
    AlertsResponse,
    DevicesResponse,
    HealthResponse,
    IngestResponse,
    ReadingsResponse,
)
from ingestion.processor import IngestionProcessor
from ingestion.storage.sqlite import SqliteTelemetryStore
from telemetry_core.config.loader import ConfigCatalog


def create_app(
    config_root: Path | None = None,
    policy_id: str | None = None,
    fleet_id: str | None = None,
    db_path: Path | None = None,
) -> FastAPI:
    resolved_config = config_root or Path(os.getenv("TELEMETRY_CONFIG_ROOT", "config"))
    resolved_policy = policy_id or os.getenv("TELEMETRY_POLICY_ID", "cold_storage_policy")
    resolved_fleet = fleet_id if fleet_id is not None else os.getenv("TELEMETRY_FLEET_ID")
    resolved_db = db_path or Path(os.getenv("TELEMETRY_DB_PATH", "data/telemetry.db"))

    catalog = ConfigCatalog(config_root=resolved_config)
    store = SqliteTelemetryStore(db_path=resolved_db)
    processor = IngestionProcessor(
        catalog=catalog,
        policy_id=resolved_policy,
        store=store,
        fleet_id=resolved_fleet,
    )

    mqtt_host = os.getenv("TELEMETRY_MQTT_HOST")
    subscriber: MqttTelemetrySubscriber | None = None
    if mqtt_host:
        subscriber = MqttTelemetrySubscriber(
            processor=processor,
            catalog=catalog,
            host=mqtt_host,
            port=int(os.getenv("TELEMETRY_MQTT_PORT", "1883")),
            default_topic=os.getenv("TELEMETRY_MQTT_TOPIC", "telemetry/#"),
            username=os.getenv("TELEMETRY_MQTT_USERNAME"),
            password=os.getenv("TELEMETRY_MQTT_PASSWORD"),
        )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if subscriber is not None:
            subscriber.start()
        try:
            yield
        finally:
            if subscriber is not None:
                subscriber.stop()

    app = FastAPI(title="IoT Telemetry Ingestion Service", lifespan=lifespan)
    app.state.processor = processor
    app.state.catalog = catalog
    app.state.store = store

    @app.get("/health", response_model=HealthResponse)
    def health() -> HealthResponse:
        devices = processor.list_device_status()
        return HealthResponse(
            status="ok",
            policy_id=resolved_policy,
            fleet_id=resolved_fleet,
            devices_tracked=len(devices),
        )

    @app.post("/v1/telemetry", response_model=IngestResponse, status_code=status.HTTP_202_ACCEPTED)
    def ingest_telemetry(
        payload: dict[str, Any] = Body(...),
        source_id: str | None = Query(default=None),
    ) -> IngestResponse:
        received_at = datetime.now(timezone.utc)
        outcomes = processor.process(
            raw_payload=payload,
            source_id=source_id,
            received_at=received_at,
        )
        return IngestResponse(accepted=len(outcomes), outcomes=outcomes)

    @app.get("/v1/readings", response_model=ReadingsResponse)
    def list_readings(
        device_id: str | None = Query(default=None),
        channel: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> ReadingsResponse:
        items = processor.list_readings(device_id=device_id, channel=channel, limit=limit)
        return ReadingsResponse(count=len(items), items=items)

    @app.get("/v1/devices", response_model=DevicesResponse)
    def list_devices() -> DevicesResponse:
        items = processor.list_device_status()
        return DevicesResponse(count=len(items), items=items)

    @app.get("/v1/alerts", response_model=AlertsResponse)
    def list_alerts(
        device_id: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> AlertsResponse:
        items = processor.list_alerts(device_id=device_id, limit=limit)
        return AlertsResponse(count=len(items), items=items)

    return app


app = create_app()
