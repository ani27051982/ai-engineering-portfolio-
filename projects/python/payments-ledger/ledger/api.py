# The HTTP API (FastAPI): routes, request models, Idempotency-Key handling, RFC 7807 errors,
# request ids, structured request logs, health checks and Prometheus metrics.
#
# Author: Animesh Kumar Dubey

"""Run with ``uvicorn ledger.api:get_app --factory``. The Java implementation serves the same
routes with the same request and response bodies."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse, Response
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, ValidationError, field_validator
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from . import __version__
from .auth import Actor, guard, load_permissions, own_merchant, require_every_route, token_check
from .config import ConfigError, Settings, postgres_sslmode
from .errors import ProblemError, not_found, unavailable, validation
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
MAX_JSON_BYTES = 64 * 1024
MULTIPART_ENVELOPE_BYTES = 16 * 1024  # boundaries and part headers around an uploaded file
REDIS_PING_LIMIT_S = 0.25
RECONCILIATIONS_PATH = "/v1/reconciliations"


# ---- request bodies (unknown fields and floats are rejected) ----------------------------------
class _Body(BaseModel):
    model_config = ConfigDict(extra="forbid")

    @field_validator("*")
    @classmethod
    def _no_nul(cls, value: Any) -> Any:
        if isinstance(value, str) and "\x00" in value:  # PostgreSQL text cannot store it
            raise ValueError("must not contain a NUL character")
        return value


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


class BodyLimitMiddleware:
    """Refuses a body over its route's limit with 413 while it is being received (or by its
    Content-Length, before the first byte), so a huge upload never fills the pod's memory."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        csv_route = scope["path"] == RECONCILIATIONS_PATH
        limit = MAX_CSV_BYTES + MULTIPART_ENVELOPE_BYTES if csv_route else MAX_JSON_BYTES
        declared = dict(scope["headers"]).get(b"content-length", b"")
        received = 0

        async def limited() -> Message:
            nonlocal received
            if declared.isdigit() and int(declared[:20]) > limit:
                raise too_large(csv_route)
            message = await receive()
            received += len(message.get("body", b""))
            if received > limit:
                raise too_large(csv_route)
            return message

        # Raised inside the route's own read of the body, so it becomes a normal problem response.
        await self.app(scope, limited, send)


def too_large(csv_route: bool) -> ProblemError:
    what, limit = ("settlement files", MAX_CSV_BYTES) if csv_route else ("JSON bodies", MAX_JSON_BYTES)
    return ProblemError(413, "payload_too_large", f"{what} are limited to {limit} bytes")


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
            sign_in=settings.sign_in.issuer if settings.sign_in else "off",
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
    sign_in = rt.settings.sign_in
    if sign_in is None and rt.store.kind == "postgres":
        raise ConfigError(
            "the ledger is on a real database, so sign-in must be on: set OIDC_ISSUER_URI and OIDC_AUDIENCE "
            "(docker compose does it)"
        )
    permissions = load_permissions()
    check = Depends(guard(token_check(sign_in) if sign_in else None, permissions))

    @asynccontextmanager
    async def lifespan(app: FastAPI):  # noqa: ANN202
        run_relay = rt.settings.outbox_relay_enabled if start_relay is None else start_relay
        if run_relay and rt.relay is not None:
            rt.relay.start()
        yield
        rt.close()

    app = FastAPI(title="Payments Ledger (Python)", version=__version__, lifespan=lifespan, dependencies=[check])
    app.state.runtime = rt
    svc = rt.service

    # ---- middleware: body limit, request id, request log, metrics -----------------------------
    app.add_middleware(BodyLimitMiddleware)  # added first, so it runs inside request_context

    @app.middleware("http")
    async def request_context(request: Request, call_next):  # noqa: ANN001, ANN202
        request_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex
        request.state.request_id = request_id[:64]  # for on_error, which runs outside this function
        token = request_id_var.set(request.state.request_id)
        start = time.perf_counter()
        status = 500
        try:
            if "\x00" in request.url.path:  # %00: no id can contain it, and PostgreSQL cannot compare it
                response: Response = problem_response(not_found("resource", request.url.path), request)
            else:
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
                        method=request.method,
                        route=template,
                        status=status,
                        duration_ms=round(elapsed * 1000, 2),
                        user=getattr(getattr(request.state, "actor", None), "name", None),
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

    @app.exception_handler(RequestValidationError)
    async def on_invalid_parameter(request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = [{"field": str(e["loc"][-1]), "message": e["msg"]} for e in exc.errors()]
        return problem_response(validation("request parameters are not valid", errors), request)

    if rt.store.kind == "postgres":
        from psycopg import OperationalError

        # No connection (also PoolTimeout), a lock not granted in time, a deadlock, a restart:
        # sending the same request again is safe, because its key either runs it or replays it.
        @app.exception_handler(OperationalError)
        async def on_database_unavailable(request: Request, exc: OperationalError) -> JSONResponse:
            logger.error("database unavailable", extra=log_fields(error=type(exc).__name__, detail=str(exc)[:300]))
            return problem_response(unavailable("the database did not answer in time; retry"), request)

    @app.exception_handler(Exception)
    async def on_error(request: Request, exc: Exception) -> JSONResponse:
        token = request_id_var.set(getattr(request.state, "request_id", None))
        try:
            logger.error("unhandled error", exc_info=exc)
            err = ProblemError(500, "internal_error", "unexpected error; see the server log")
            err.headers["X-Request-ID"] = request_id_var.get() or ""
            return problem_response(err, request)
        finally:
            request_id_var.reset(token)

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

    # ---- who is signed in ----------------------------------------------------------------------
    @app.get("/v1/me")
    async def me(request: Request) -> dict[str, Any]:
        actor: Actor = request.state.actor
        return {
            "sign_in": sign_in is not None,
            "name": actor.name,
            "full_name": actor.full_name,
            "roles": sorted(actor.roles),
            "merchant_id": actor.merchant_id,
        }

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
        by: Actor = request.state.actor
        scope = svc.merchant_scope(body.merchant_id)
        own_merchant(by, body.merchant_id)  # before the key is used, as in payment_scope
        return await mutate(
            request,
            scope,
            raw,
            lambda t: svc.create_payment(
                body.merchant_id,
                body.amount,
                body.currency,
                body.customer_ref,
                body.description,
                capture=body.capture,
                idem=t,
                by=by,
            ),
        )

    @app.get("/v1/payments")
    def list_payments(
        request: Request, state: str | None = None, merchant_id: str | None = None, limit: int = 100
    ) -> dict[str, Any]:
        by: Actor = request.state.actor
        if by.merchant_only:
            if by.merchant_id is None or (merchant_id and not by.may_know(merchant_id)):
                return {"items": [], "count": 0, "limit": limit}
            merchant_id = by.merchant_id
        return svc.list_payments(state, merchant_id, limit)

    @app.get("/v1/payments/{payment_id}")
    def get_payment(payment_id: str, request: Request) -> dict[str, Any]:
        return svc.get_payment(payment_id, request.state.actor)

    @app.post("/v1/payments/{payment_id}/capture")
    async def capture(payment_id: str, request: Request) -> Response:
        raw = await request.body()
        body = parse_body(CaptureRequest, raw, allow_empty=True)
        by: Actor = request.state.actor
        scope = await run_in_threadpool(svc.payment_scope, payment_id, by)
        return await mutate(request, scope, raw, lambda t: svc.capture(payment_id, body.amount, idem=t, by=by))

    @app.post("/v1/payments/{payment_id}/void")
    async def void(payment_id: str, request: Request) -> Response:
        raw = await request.body()
        parse_body(EmptyBody, raw, allow_empty=True)
        by: Actor = request.state.actor
        scope = await run_in_threadpool(svc.payment_scope, payment_id, by)
        return await mutate(request, scope, raw, lambda t: svc.void(payment_id, idem=t, by=by))

    @app.post("/v1/payments/{payment_id}/refunds")
    async def refund(payment_id: str, request: Request) -> Response:
        raw = await request.body()
        body = parse_body(RefundRequest, raw)
        by: Actor = request.state.actor
        scope = await run_in_threadpool(svc.payment_scope, payment_id, by)
        return await mutate(
            request, scope, raw, lambda t: svc.refund(payment_id, body.amount, body.reason, idem=t, by=by)
        )

    # ---- ledger ------------------------------------------------------------------------------
    @app.get("/v1/ledger/transactions/{tx_id}")
    def get_transaction(tx_id: str) -> dict[str, Any]:
        return svc.get_transaction(tx_id)

    @app.get("/v1/ledger/trial-balance")
    def trial_balance() -> dict[str, Any]:
        return svc.trial_balance()

    # ---- reconciliation ----------------------------------------------------------------------
    @app.post(RECONCILIATIONS_PATH)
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
            raise too_large(csv_route=True)
        # The hash covers the file itself, not the multipart envelope, whose boundary changes.
        by: Actor = request.state.actor
        return await mutate(request, PLATFORM_SCOPE, data, lambda t: svc.reconcile(data, idem=t, by=by))

    @app.get("/v1/reconciliations/{rec_id}")
    def get_reconciliation(rec_id: str) -> dict[str, Any]:
        return svc.get_reconciliation(rec_id)

    # ---- operations --------------------------------------------------------------------------
    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:  # async: it answers even when every worker thread is busy
        return {"status": "ok", "version": __version__}

    @app.get("/readyz")
    async def readyz() -> JSONResponse:
        # to_thread uses other threads than the routes, which may all be waiting for the database.
        checks: dict[str, str] = {}
        ready = True
        try:
            await asyncio.to_thread(rt.store.ping)
            checks["store"] = f"ok ({rt.store.kind})"
        except Exception as exc:  # noqa: BLE001
            checks["store"] = f"error: {type(exc).__name__}"
            ready = False
        if rt.cache is not None:
            try:
                await asyncio.wait_for(asyncio.to_thread(rt.cache.ping), REDIS_PING_LIMIT_S)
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

    require_every_route(app.routes, permissions)
    return app


def get_app() -> FastAPI:
    """uvicorn factory: settings from the environment."""
    return create_app()


def json_body(response: Response) -> Any:
    return json.loads(bytes(response.body))
