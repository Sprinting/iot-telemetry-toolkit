from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI

from ingestion.api.broker import EventBroker
from ingestion.api.routes import create_api_router
from ingestion.inputs.http import create_http_input_router
from ingestion.inputs.mqtt import MqttTelemetrySubscriber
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
    broker = EventBroker()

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
    app.state.broker = broker

    app.include_router(create_http_input_router(processor=processor, broker=broker))
    app.include_router(
        create_api_router(
            processor=processor,
            broker=broker,
            policy_id=resolved_policy,
            fleet_id=resolved_fleet,
        )
    )
    return app


app = create_app()
