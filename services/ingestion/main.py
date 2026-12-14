from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from ingestion.api.broker import EventBroker
from ingestion.api.routes import create_api_router
from ingestion.clock import IngestionClock, ManualClock, SystemClock
from ingestion.inputs.http import create_http_input_router
from ingestion.inputs.mqtt import MqttTelemetrySubscriber
from ingestion.processor import IngestionProcessor
from ingestion.staleness import StalenessSweeper

_DEFAULT_CONFIG_ROOT = Path(__file__).resolve().parents[2] / "config"


def _build_env_mqtt_subscriber(
    processor: IngestionProcessor,
    broker: EventBroker,
    clock: IngestionClock,
) -> MqttTelemetrySubscriber | None:
    host = os.environ.get("TELEMETRY_MQTT_HOST")
    if not host:
        return None
    return MqttTelemetrySubscriber(
        processor=processor,
        host=host,
        port=int(os.environ.get("TELEMETRY_MQTT_PORT", "1883")),
        default_topic=os.environ.get("TELEMETRY_MQTT_TOPIC", "telemetry/#"),
        username=os.environ.get("TELEMETRY_MQTT_USERNAME"),
        password=os.environ.get("TELEMETRY_MQTT_PASSWORD"),
        broker=broker,
        clock=clock,
    )


def create_app(
    config_root: Path | None = None,
    policy_id: str | None = None,
    db_path: str | Path | None = None,
    fleet_id: str | None = None,
    processor: IngestionProcessor | None = None,
    mqtt_subscriber: MqttTelemetrySubscriber | None = None,
    broker: EventBroker | None = None,
    staleness_interval_seconds: float | None = None,
    clock: IngestionClock | None = None,
    enable_test_clock: bool | None = None,
) -> FastAPI:
    owns_processor = processor is None
    if processor is None:
        resolved_root = config_root or Path(
            os.environ.get("TELEMETRY_CONFIG_ROOT", str(_DEFAULT_CONFIG_ROOT))
        )
        resolved_policy = policy_id or os.environ.get("TELEMETRY_POLICY_ID", "cold_storage_policy")
        resolved_db = db_path if db_path is not None else os.environ.get("TELEMETRY_DB_PATH", ":memory:")
        resolved_fleet = fleet_id if fleet_id is not None else os.environ.get("TELEMETRY_FLEET_ID")
        active_processor = IngestionProcessor.from_catalog(
            config_root=resolved_root,
            policy_id=resolved_policy,
            db_path=resolved_db,
            fleet_id=resolved_fleet,
        )
    else:
        active_processor = processor

    test_clock_enabled = (
        enable_test_clock
        if enable_test_clock is not None
        else os.environ.get("TELEMETRY_TEST_CLOCK", "").lower() in {"1", "true", "yes"}
    )
    if clock is not None:
        active_clock: IngestionClock = clock
    elif test_clock_enabled:
        active_clock = ManualClock()
    else:
        active_clock = SystemClock()

    active_broker = broker or EventBroker()
    active_mqtt = (
        mqtt_subscriber
        if mqtt_subscriber is not None
        else _build_env_mqtt_subscriber(active_processor, active_broker, active_clock)
    )
    resolved_interval = (
        staleness_interval_seconds
        if staleness_interval_seconds is not None
        else float(os.environ.get("TELEMETRY_STALENESS_INTERVAL_SECONDS", "1.0"))
    )
    sweeper = (
        StalenessSweeper(
            processor=active_processor,
            interval_seconds=resolved_interval,
            broker=active_broker,
            clock=active_clock,
        )
        if resolved_interval > 0.0
        else None
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if active_mqtt is not None:
            active_mqtt.start()
        if sweeper is not None:
            sweeper.start()
        try:
            yield
        finally:
            if sweeper is not None:
                sweeper.stop()
            active_broker.close()
            if active_mqtt is not None:
                active_mqtt.stop()
            if owns_processor:
                active_processor.close()

    app = FastAPI(title="IoT Telemetry Ingestion", version="0.1.0", lifespan=lifespan)
    cors_raw = os.environ.get("TELEMETRY_CORS_ORIGINS", "*")
    cors_origins = [origin.strip() for origin in cors_raw.split(",") if origin.strip()]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins or ["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.state.processor = active_processor
    app.state.broker = active_broker
    app.state.clock = active_clock
    app.state.mqtt_subscriber = active_mqtt
    app.state.staleness_sweeper = sweeper
    app.include_router(
        create_http_input_router(active_processor, broker=active_broker, clock=active_clock)
    )
    app.include_router(
        create_api_router(
            active_processor,
            broker=active_broker,
            clock=active_clock,
            enable_test_clock=test_clock_enabled,
        )
    )
    return app
