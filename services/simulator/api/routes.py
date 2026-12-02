from __future__ import annotations

from fastapi import APIRouter, HTTPException, status

from simulator.api.manager import SimulationRunManager
from simulator.api.schemas import CatalogResponse, RunSnapshot, StartRunRequest
from telemetry_core.config.loader import ConfigCatalog, ConfigValidationError


def create_router(manager: SimulationRunManager, catalog: ConfigCatalog) -> APIRouter:
    router = APIRouter()

    @router.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @router.get("/v1/catalog", response_model=CatalogResponse)
    def get_catalog() -> CatalogResponse:
        return CatalogResponse(
            profiles=catalog.list_profiles(),
            fleets=catalog.list_fleets(),
            scenarios=catalog.list_scenarios(),
        )

    @router.post("/v1/runs", response_model=RunSnapshot, status_code=status.HTTP_201_CREATED)
    def start_run(request: StartRunRequest) -> RunSnapshot:
        try:
            return manager.start_run(request)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
        except ConfigValidationError as exc:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    @router.get("/v1/runs", response_model=list[RunSnapshot])
    def list_runs() -> list[RunSnapshot]:
        return manager.list_runs()

    @router.get("/v1/runs/{run_id}", response_model=RunSnapshot)
    def get_run(run_id: str) -> RunSnapshot:
        try:
            return manager.get_run(run_id)
        except KeyError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    @router.post("/v1/runs/{run_id}/stop", response_model=RunSnapshot)
    def stop_run(run_id: str) -> RunSnapshot:
        try:
            return manager.stop_run(run_id)
        except KeyError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    return router
