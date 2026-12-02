from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI

from simulator.api.manager import SimulationRunManager, SinkFactory
from simulator.api.routes import create_router
from simulator.engine.simulator import SimulationEngine
from telemetry_core.config.loader import ConfigCatalog

_DEFAULT_CONFIG_ROOT = Path(__file__).resolve().parents[2] / "config"


def create_app(
    config_root: Path | None = None,
    engine: SimulationEngine | None = None,
    sink_factory: SinkFactory | None = None,
) -> FastAPI:
    resolved_root = config_root or Path(os.environ.get("TELEMETRY_CONFIG_ROOT", str(_DEFAULT_CONFIG_ROOT)))
    catalog = ConfigCatalog(config_root=resolved_root)
    manager = SimulationRunManager(catalog=catalog, engine=engine, sink_factory=sink_factory)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            manager.shutdown()

    app = FastAPI(title="IoT Telemetry Simulator", version="0.1.0", lifespan=lifespan)
    app.state.catalog = catalog
    app.state.run_manager = manager
    app.include_router(create_router(manager, catalog))
    return app


app = create_app()
