# Author: Animesh Kumar Dubey

"""FastAPI application: public prediction API plus token protected admin API."""

from __future__ import annotations

import hmac
import logging
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any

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


def build_service(
    settings: Settings,
    registry: ModelRegistry | None = None,
    *,
    pool: Any = None,
    kafka_producer: Any = None,
) -> tuple[ServingService, Any]:
    """Wire the service from settings. Returns the service and the Postgres pool it
    opened (or None). ``pool`` and ``kafka_producer`` let tests inject their own."""
    owned_pool = None
    needs_pg = settings.database_url and (
        settings.resolved_prediction_log == "postgres"
        or (registry is None and settings.registry_backend in ("auto", "postgres"))
    )
    if pool is None and needs_pg:
        from .db import make_pool, migrate

        pool = owned_pool = make_pool(
            settings.database_url, settings.db_pool_min, settings.db_pool_max,
            application_name=f"model-serving-gateway-{settings.replica_id}"[:63],
        )
        if settings.db_migrate_on_start:
            migrate(pool)

    registry = registry or build_registry(
        settings.registry_dir,
        settings.model_name,
        settings.mlflow_tracking_uri,
        backend=settings.registry_backend,
        pool=pool if settings.registry_backend in ("auto", "postgres") else None,
        artifact_dir=settings.artifact_dir,
        actor=settings.replica_id,
    )

    pg_log = writer = None
    if settings.resolved_prediction_log == "postgres":
        from .pg_log import DirectWriter, PostgresPredictionLog

        pg_log = PostgresPredictionLog(pool)
        if settings.prediction_transport == "direct":
            writer = DirectWriter(pg_log, max_queue=settings.pg_writer_queue)

    events = None
    if settings.kafka_on or kafka_producer is not None:
        from .events.kafka import make_producer
        from .events.publishers import AsyncPublisher
        from .events.sink import EventPublisher

        # Not "or": a producer with an empty queue has len() 0 and is falsy.
        producer = kafka_producer if kafka_producer is not None else make_producer(
            settings, "gateway")
        events = EventPublisher(settings, AsyncPublisher(producer))

    service_ref: dict[str, ServingService] = {}
    router_store = None
    if settings.redis_url:
        from .router_store import RedisRouterStore

        router_store = RedisRouterStore.from_url(
            settings.redis_url,
            registry,
            settings.model_name,
            ca_cert=settings.redis_ca_cert,
            prefix=settings.redis_key_prefix,
            cache_ttl_s=settings.router_cache_ttl_s,
            lock_ttl_s=settings.release_lock_ttl_s,
            replica_id=settings.replica_id,
            on_change=lambda state: service_ref["s"].on_router_change(state)
            if "s" in service_ref else None,
        )
    service = ServingService(
        settings, registry, router_store=router_store, pg_log=pg_log, writer=writer,
        events=events,
    )
    service_ref["s"] = service
    return service, owned_pool


def create_app(
    settings: Settings | None = None,
    registry: ModelRegistry | None = None,
    *,
    pool: Any = None,
    kafka_producer: Any = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    service, owned_pool = build_service(settings, registry, pool=pool,
                                        kafka_producer=kafka_producer)
    try:
        service.warm_up()
    except Exception as exc:  # keep serving /health so the failure is visible
        logger.error("model warm up failed: %s", exc)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        # Graceful shutdown (SIGTERM from Kubernetes or docker compose): flush Kafka and
        # the Postgres writer, stop the Redis listener, close the pool.
        service.close()
        if owned_pool is not None:
            owned_pool.close()

    app = FastAPI(
        title="Model Serving Gateway (shadow, canary, promote, rollback)",
        version=__version__,
        lifespan=lifespan,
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

    @app.get("/livez")
    def livez() -> dict:
        """Liveness: the process answers. Unlike /health it does not need a model."""
        return {"status": "alive"}

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics() -> str:
        return service.render_metrics()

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
        return service.reset_comparison()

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
