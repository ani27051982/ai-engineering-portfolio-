"""FastAPI application: public prediction API plus token protected admin API."""

from __future__ import annotations

import hmac
import logging
import uuid
from typing import Annotated

from fastapi import BackgroundTasks, Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from . import __version__
from .config import Settings
from .registry import ModelRegistry, build_registry
from .routing import Mode
from .service import ServiceError, ServingService

logger = logging.getLogger(__name__)


class PredictRequest(BaseModel):
    features: list[float] = Field(min_length=1, description="One row of numeric features.")
    request_id: str | None = Field(
        default=None,
        max_length=200,
        description="Stable caller or request key used for canary bucketing.",
    )


class PredictResponse(BaseModel):
    prediction: int
    probability: float = Field(description="Model probability for class 1.")
    model_version: str
    route: str = Field(description="production, shadow or canary")
    request_id: str


class RouterUpdate(BaseModel):
    candidate_version: str | None = None
    mode: Mode | None = None
    canary_percent: float | None = Field(default=None, ge=0, le=100)
    clear_candidate: bool = False


def create_app(
    settings: Settings | None = None, registry: ModelRegistry | None = None
) -> FastAPI:
    settings = settings or Settings.from_env()
    registry = registry or build_registry(
        settings.registry_dir, settings.model_name, settings.mlflow_tracking_uri
    )
    service = ServingService(settings, registry)
    try:
        service.warm_up()
    except Exception as exc:  # keep serving /health so the failure is visible
        logger.error("model warm up failed: %s", exc)

    app = FastAPI(
        title="Model Serving Gateway (shadow, canary, promote, rollback)",
        version=__version__,
    )
    app.state.service = service

    @app.exception_handler(ServiceError)
    async def _service_error(_: Request, exc: ServiceError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    def require_admin(
        x_admin_token: Annotated[str | None, Header()] = None,
    ) -> None:
        if not settings.admin_token:
            raise HTTPException(503, "admin API disabled: set ADMIN_TOKEN to enable it")
        if not x_admin_token or not hmac.compare_digest(
            x_admin_token.encode(), settings.admin_token.encode()
        ):
            raise HTTPException(401, "missing or invalid X-Admin-Token")

    admin = [Depends(require_admin)]

    @app.get("/health")
    def health() -> JSONResponse:
        state = service.state.to_dict()
        ok = state["production_version"] is not None
        body = {"status": "ok" if ok else "no_model", **state}
        return JSONResponse(status_code=200 if ok else 503, content=body)

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics() -> str:
        return service.metrics.render()

    @app.post("/predict", response_model=PredictResponse)
    def predict(
        body: PredictRequest,
        background: BackgroundTasks,
        x_request_id: Annotated[str | None, Header()] = None,
    ) -> dict:
        request_id = body.request_id or x_request_id or uuid.uuid4().hex
        response, mirror_task = service.predict(body.features, request_id)
        if mirror_task is not None:
            # Runs after the response has been built, off the caller's result path.
            background.add_task(mirror_task)
        return response

    @app.get("/admin/router", dependencies=admin)
    def get_router() -> dict:
        return service.state.to_dict()

    @app.post("/admin/router", dependencies=admin)
    def update_router(update: RouterUpdate) -> dict:
        return service.configure_router(
            candidate_version=update.candidate_version,
            mode=update.mode.value if update.mode else None,
            canary_percent=update.canary_percent,
            clear_candidate=update.clear_candidate,
        )

    @app.get("/admin/compare", dependencies=admin)
    def compare() -> dict:
        return service.compare()

    @app.post("/admin/compare/reset", dependencies=admin)
    def reset_compare() -> dict:
        service.log.clear()
        return {"cleared": True}

    @app.post("/admin/promote", dependencies=admin)
    def promote() -> dict:
        return service.promote()

    @app.post("/admin/rollback", dependencies=admin)
    def rollback() -> dict:
        return service.rollback()

    @app.get("/admin/models", dependencies=admin)
    def models() -> dict:
        return service.models()

    return app


def get_app() -> FastAPI:
    """Factory for ``uvicorn --factory app.main:get_app``."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    return create_app()
