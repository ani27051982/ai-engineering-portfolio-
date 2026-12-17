# The HTTP API (FastAPI): routes, request models, Idempotency-Key handling, RFC 7807 errors,
# request ids, structured request logs, health checks and Prometheus metrics.
#
# Author: Animesh Kumar Dubey

"""Run with ``uvicorn ledger.api:get_app --factory``. The Java implementation serves the same
routes with the same request and response bodies."""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, ValidationError
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import __version__
from .config import Settings, postgres_sslmode
from .errors import ProblemError, validation
from .idempotency import HEADER, PROBLEM_JSON, REPLAYED_HEADER, IdempotencyExecutor, StoredResponse, validate_key
from .ids import IdGenerator, utc_now
from .logging_setup import configure_logging, log_fields, request_id_var
from .metrics import Metrics
from .processor import STAND_IN_LABEL
from .relay import OutboxRelay, build_publisher
from .service import PLATFORM_SCOPE, LedgerService
from .store import build_store
from .store.base import Store

logger = logging.getLogger("ledger.api")

MAX_CSV_BYTES = 10 * 1024 * 1024


# ---- request bodies (unknown fields and floats are rejected) ----------------------------------
class _Body(BaseModel):
    model_config = ConfigDict(extra="forbid")


class AccountCreate(_Body):
    code: str = Field(min_length=3, max_length=120)
    type: str
    currency: str = Field(min_length=3, max_length=3)


class MerchantCreate(_Body):
    id: str = Field(min_length=2, max_length=63)
    name: str = Field(min_length=1, max_length=200)
    fee_bps: StrictInt | None = None
    fee_fixed: StrictInt | None = None


class PaymentCreate(_Body):
    merchant_id: str = Field(min_length=2, max_length=63)
    amount: StrictInt
    currency: str = Field(min_length=3, max_length=3)
    customer_ref: str = Field(default="", max_length=120)
    description: str = Field(default="", max_length=500)
    capture: StrictBool = False


class CaptureRequest(_Body):
    amount: StrictInt | None = None


class RefundRequest(_Body):
    amount: StrictInt
    reason: str = Field(default="", max_length=200)


class EmptyBody(_Body):
    pass


def parse_body(model: type[BaseModel], raw: bytes, allow_empty: bool = False) -> Any:
    if allow_empty and not raw.strip():
        return model()
    try:
        return model.model_validate_json(raw or b"")
    except ValidationError as exc:
        errors = [
            {"field": ".".join(str(p) for p in e["loc"]) or "(body)", "message": e["msg"]}
            for e in exc.errors(include_url=False)
        ]
        raise validation("request body is not valid", errors) from None


# ---- runtime ----------------------------------------------------------------------------------
@dataclass
class Runtime:
    settings: Settings
    store: Store
    metrics: Metrics
    service: LedgerService
    executor: IdempotencyExecutor
    relay: OutboxRelay | None = None
    publisher: Any = None
    cache: Any = None
    started_at: float = field(default_factory=time.monotonic)

    def close(self) -> None:
        if self.relay is not None:
            self.relay.stop()
            self.relay.drain(max_passes=5)
        if self.publisher is not None:
            self.publisher.close()
        if self.cache is not None:
            self.cache.close()
        self.store.close()


def build_runtime(
    settings: Settings | None = None,
    store: Store | None = None,
    metrics: Metrics | None = None,
    ids: IdGenerator | None = None,
    clock: Callable[[], datetime] | None = None,
    cache: Any = None,
) -> Runtime:
    settings = settings or Settings.from_env()
    metrics = metrics or Metrics()
    store = store or build_store(settings)
    clock = clock or utc_now
    if cache is None and settings.redis_url:
        from .cache import RedisIdempotencyCache

        cache = RedisIdempotencyCache.from_settings(settings, metrics)
    service = LedgerService(store, settings, metrics, ids=ids, clock=clock)
    executor = IdempotencyExecutor(
        store, metrics, clock, settings.idempotency_lock_timeout_s, settings.idempotency_ttl_s, cache
    )
    publisher = build_publisher(settings, store)
    relay = OutboxRelay(store, publisher, metrics, settings.outbox_batch, settings.outbox_relay_interval_s)
    logger.info(
        "ledger runtime ready",
        extra=log_fields(
            store=store.kind,
            redis=bool(settings.redis_url),
            kafka=settings.kafka_on,
            postgres_sslmode=postgres_sslmode(settings.database_url) if settings.database_url else None,
            processor=STAND_IN_LABEL,
            version=__version__,
        ),
    )
    return Runtime(settings, store, metrics, service, executor, relay, publisher, cache)


def problem_response(err: ProblemError, request: Request) -> JSONResponse:
    body = err.body(instance=request.url.path, request_id=request_id_var.get())
    return JSONResponse(body, status_code=err.status, media_type=PROBLEM_JSON, headers=err.headers or None)


def stored_to_response(stored: StoredResponse) -> Response:
    headers = dict(stored.headers or {})
    if stored.replayed:
        headers[REPLAYED_HEADER] = "true"
    return Response(stored.body, status_code=stored.status, media_type=stored.content_type, headers=headers)


def create_app(runtime: Runtime | None = None, start_relay: bool | None = None) -> FastAPI:
    configure_logging()
    rt = runtime or build_runtime()

    @asynccontextmanager
    async def lifespan(app: FastAPI):  # noqa: ANN202
        run_relay = rt.settings.outbox_relay_enabled if start_relay is None else start_relay
        if run_relay and rt.relay is not None:
            rt.relay.start()
        yield
        rt.close()

    app = FastAPI(title="Payments Ledger (Python)", version=__version__, lifespan=lifespan)
    app.state.runtime = rt
    svc = rt.service

    # ---- middleware: request id, request log, metrics ----------------------------------------
    @app.middleware("http")
    async def request_context(request: Request, call_next):  # noqa: ANN001, ANN202
        request_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex
        token = request_id_var.set(request_id[:64])
        start = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Request-ID"] = request_id_var.get() or ""
            return response
        finally:
            elapsed = time.perf_counter() - start
            route = request.scope.get("route")
            template = getattr(route, "path", "unmatched")
            if template not in ("/metrics", "/healthz", "/readyz"):
                rt.metrics.inc("ledger_http_requests_total", method=request.method, route=template, status=str(status))
                rt.metrics.observe("ledger_http_request_duration_seconds", elapsed, route=template)
                logger.info(
                    "request",
                    extra=log_fields(
                        method=request.method, route=template, status=status, duration_ms=round(elapsed * 1000, 2)
                    ),
                )
            request_id_var.reset(token)

    @app.exception_handler(ProblemError)
    async def on_problem(request: Request, exc: ProblemError) -> JSONResponse:
        if exc.status >= 500:
            logger.error("request failed", extra=log_fields(code=exc.code, detail=exc.detail))
        elif exc.code == "illegal_transition":
            rt.metrics.inc("ledger_state_conflicts_total")
        return problem_response(exc, request)

    @app.exception_handler(StarletteHTTPException)
    async def on_http(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = "not_found" if exc.status_code == 404 else "validation_error"
        return problem_response(ProblemError(exc.status_code, code, str(exc.detail)), request)

    @app.exception_handler(Exception)
    async def on_error(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("unhandled error")
        return problem_response(ProblemError(500, "internal_error", "unexpected error; see the server log"), request)

    # ---- idempotent mutation helper ----------------------------------------------------------
    async def mutate(
        request: Request, scope: str, raw: bytes, run: Callable[[Any], tuple[int, dict[str, Any]]]
    ) -> Response:
        key = validate_key(request.headers.get(HEADER))

        def problem_body(err: ProblemError) -> dict[str, Any]:
            if err.code == "illegal_transition":
                rt.metrics.inc("ledger_state_conflicts_total")
            return err.body(instance=request.url.path, request_id=request_id_var.get())

        stored = await run_in_threadpool(
            rt.executor.execute,
            scope=scope,
            key=key,
            method=request.method,
            path=request.url.path,
            raw_body=raw,
            run=run,
            problem_body=problem_body,
        )
        return stored_to_response(stored)

    # ---- accounts ----------------------------------------------------------------------------
    @app.post("/v1/accounts")
    async def create_account(request: Request) -> Response:
        raw = await request.body()
        body = parse_body(AccountCreate, raw)
        return await mutate(
            request, PLATFORM_SCOPE, raw, lambda t: svc.create_account(body.code, body.type, body.currency, idem=t)
        )

    @app.get("/v1/accounts/{account_id}")
    def get_account(account_id: str) -> dict[str, Any]:
        return svc.get_account(account_id)

    @app.get("/v1/accounts/{account_id}/balance")
    def get_balance(account_id: str) -> dict[str, Any]:
        return svc.account_balance(account_id)

    @app.get("/v1/accounts/{account_id}/postings")
    def get_postings(account_id: str, limit: int = 50) -> dict[str, Any]:
        return svc.account_postings(account_id, limit)

    # ---- merchants ---------------------------------------------------------------------------
    @app.post("/v1/merchants")
    async def create_merchant(request: Request) -> Response:
        raw = await request.body()
        body = parse_body(MerchantCreate, raw)
        return await mutate(
            request,
            PLATFORM_SCOPE,
            raw,
            lambda t: svc.create_merchant(body.id, body.name, body.fee_bps, body.fee_fixed, idem=t),
        )

    # ---- payments ----------------------------------------------------------------------------
    @app.post("/v1/payments")
    async def create_payment(request: Request) -> Response:
        raw = await request.body()
        body = parse_body(PaymentCreate, raw)
        return await mutate(
            request,
            svc.merchant_scope(body.merchant_id),
            raw,
            lambda t: svc.create_payment(
                body.merchant_id,
                body.amount,
                body.currency,
                body.customer_ref,
                body.description,
                capture=body.capture,
                idem=t,
            ),
        )

    @app.get("/v1/payments")
    def list_payments(state: str | None = None, merchant_id: str | None = None, limit: int = 100) -> dict[str, Any]:
        return svc.list_payments(state, merchant_id, limit)

    @app.get("/v1/payments/{payment_id}")
    def get_payment(payment_id: str) -> dict[str, Any]:
        return svc.get_payment(payment_id)

    @app.post("/v1/payments/{payment_id}/capture")
    async def capture(payment_id: str, request: Request) -> Response:
        raw = await request.body()
        body = parse_body(CaptureRequest, raw, allow_empty=True)
        scope = await run_in_threadpool(svc.payment_scope, payment_id)
        return await mutate(request, scope, raw, lambda t: svc.capture(payment_id, body.amount, idem=t))

    @app.post("/v1/payments/{payment_id}/void")
    async def void(payment_id: str, request: Request) -> Response:
        raw = await request.body()
        parse_body(EmptyBody, raw, allow_empty=True)
        scope = await run_in_threadpool(svc.payment_scope, payment_id)
        return await mutate(request, scope, raw, lambda t: svc.void(payment_id, idem=t))

    @app.post("/v1/payments/{payment_id}/refunds")
    async def refund(payment_id: str, request: Request) -> Response:
        raw = await request.body()
        body = parse_body(RefundRequest, raw)
        scope = await run_in_threadpool(svc.payment_scope, payment_id)
        return await mutate(request, scope, raw, lambda t: svc.refund(payment_id, body.amount, body.reason, idem=t))

    # ---- ledger ------------------------------------------------------------------------------
    @app.get("/v1/ledger/transactions/{tx_id}")
    def get_transaction(tx_id: str) -> dict[str, Any]:
        return svc.get_transaction(tx_id)

    @app.get("/v1/ledger/trial-balance")
    def trial_balance() -> dict[str, Any]:
        return svc.trial_balance()

    # ---- reconciliation ----------------------------------------------------------------------
    @app.post("/v1/reconciliations")
    async def reconcile(request: Request) -> Response:
        content_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
        if content_type == "multipart/form-data":
            form = await request.form()
            upload = form.get("file")
            if upload is None or isinstance(upload, str):
                raise validation("multipart body needs a 'file' part holding the CSV")
            data = await upload.read()
        elif content_type in ("text/csv", "text/plain", "application/csv"):
            data = await request.body()
        else:
            raise ProblemError(
                415,
                "unsupported_media_type",
                "send the settlement file as text/csv or multipart/form-data (part 'file')",
            )
        if len(data) > MAX_CSV_BYTES:
            raise ProblemError(413, "payload_too_large", f"settlement files are limited to {MAX_CSV_BYTES} bytes")
        # The hash covers the file itself, not the multipart envelope, whose boundary changes.
        return await mutate(request, PLATFORM_SCOPE, data, lambda t: svc.reconcile(data, idem=t))

    @app.get("/v1/reconciliations/{rec_id}")
    def get_reconciliation(rec_id: str) -> dict[str, Any]:
        return svc.get_reconciliation(rec_id)

    # ---- operations --------------------------------------------------------------------------
    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        return {"status": "ok", "version": __version__}

    @app.get("/readyz")
    def readyz() -> JSONResponse:
        checks: dict[str, str] = {}
        ready = True
        try:
            rt.store.ping()
            checks["store"] = f"ok ({rt.store.kind})"
        except Exception as exc:  # noqa: BLE001
            checks["store"] = f"error: {type(exc).__name__}"
            ready = False
        if rt.cache is not None:
            try:
                rt.cache.ping()
                checks["redis"] = "ok"
            except Exception as exc:  # noqa: BLE001 - Redis is a cache: degraded, still ready
                checks["redis"] = f"degraded: {type(exc).__name__}"
        checks["kafka"] = "outbox relay to Kafka" if rt.settings.kafka_on else "off (in-process projection)"
        return JSONResponse({"ready": ready, "checks": checks}, status_code=200 if ready else 503)

    @app.get("/metrics")
    def metrics() -> PlainTextResponse:
        try:
            rt.metrics.set("ledger_outbox_pending", rt.store.outbox_pending())
            with rt.store.uow() as work:
                rt.metrics.set("ledger_journal_transactions", work.count_transactions())
        except Exception:  # noqa: BLE001 - metrics must render even when the database is down
            logger.warning("metrics gauges unavailable")
        return PlainTextResponse(rt.metrics.render(), media_type="text/plain; version=0.0.4")

    return app


def get_app() -> FastAPI:
    """uvicorn factory: settings from the environment."""
    return create_app()


def json_body(response: Response) -> Any:
    return json.loads(bytes(response.body))
