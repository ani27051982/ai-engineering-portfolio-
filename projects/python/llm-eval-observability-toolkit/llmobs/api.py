# HTTP API of the collector and query service (FastAPI), the same paths and JSON as the Java
# implementation (docs/contract.md): span ingest, trace list and span tree, metric summaries,
# alerts, offline run reports and the gate, health and readiness, Prometheus exposition.
# Every request gets a correlation id (X-Request-ID, or a new one) that is in every log line.
# Nothing that can wait (Redis, the database, parsing a large body) runs on the event loop, so one
# slow request does not hold up the others or the liveness probe.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import hmac
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from urllib.parse import parse_qsl, urlencode

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from llmobs import __version__
from llmobs.aggregation import list_traces, metrics_summary, trace_detail
from llmobs.alerts import alert_dict
from llmobs.collector import BadBatch, BatchTooLarge
from llmobs.logging_setup import correlation_id
from llmobs.offline import GateInputError, gate
from llmobs.platform import Platform
from llmobs.store.base import TraceFilter
from llmobs.util import parse_iso, unstorable

log = logging.getLogger("llmobs.api")


MAX_RUN_ID = 200


def _time(value: str | None, name: str) -> datetime | None:
    if value is None:
        return None
    try:
        return parse_iso(value)
    except ValueError as exc:
        raise HTTPException(400, f"{name} must be an ISO-8601 time, for example 2026-12-01T13:00:00Z") from exc


def _without_empty_parameters(query: bytes) -> bytes:
    """`?route=&limit=20` as `?limit=20`: an empty parameter means no filter, or the default."""
    pairs = parse_qsl(query.decode("latin-1"), keep_blank_values=True)
    if all(value for _, value in pairs):
        return query
    return urlencode([(name, value) for name, value in pairs if value]).encode("ascii")


async def _body(request: Request, limit: int) -> bytes:
    """The request body; 413 as soon as it is over the limit, also when it is sent in chunks."""
    too_large = HTTPException(413, f"the body is larger than {limit} bytes")
    length = request.headers.get("content-length", "")
    if length.isdigit() and int(length) > limit:
        raise too_large
    parts, size = [], 0
    async for part in request.stream():
        size += len(part)
        if size > limit:
            raise too_large
        parts.append(part)
    return b"".join(parts)


def _json(body: bytes) -> Any:
    try:
        return json.loads(body)
    except (ValueError, RecursionError) as exc:  # not JSON, not UTF-8, or nested too deeply
        raise HTTPException(400, "body is not valid JSON") from exc


def create_app(platform: Platform | None = None, *, background: bool = False) -> FastAPI:
    """background: start the outbox relay (Kafka mode) and the alert schedule with the app."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        plat: Platform = app.state.platform
        if background:
            if plat.bus is None:
                plat.relay.start(plat.settings.outbox_poll_s)
            if plat.settings.alerts_schedule:
                plat.alerts.start()
        yield
        if background:
            plat.alerts.stop()
            plat.relay.stop()

    app = FastAPI(title="llmobs: LLM evaluation and observability toolkit", version=__version__, lifespan=lifespan)
    app.state.platform = platform or Platform.build()

    def plat() -> Platform:
        return app.state.platform

    @app.middleware("http")
    async def request_context(request: Request, call_next: Any) -> Response:
        rid = request.headers.get("x-request-id") or uuid.uuid4().hex
        token = correlation_id.set(rid)
        started = time.perf_counter()
        try:
            request.scope["query_string"] = _without_empty_parameters(request.scope["query_string"])
            if "\x00" in request.url.path or b"%00" in request.scope["query_string"]:
                response: Response = JSONResponse({"detail": "a NUL character is not allowed"}, status_code=400)
            else:
                response = await call_next(request)
        except Exception:
            log.exception("unhandled error", extra={"path": request.url.path})
            response = JSONResponse({"detail": "internal error"}, status_code=500)
        finally:
            correlation_id.reset(token)
        response.headers["X-Request-ID"] = rid
        if request.url.path not in ("/healthz", "/metrics"):
            log.info(
                "request",
                extra={
                    "method": request.method,
                    "path": request.url.path,
                    "status": response.status_code,
                    "correlation_id": rid,
                    "ms": round((time.perf_counter() - started) * 1000, 1),
                },
            )
        return response

    # ------------------------------------------------------------ ingest

    def require_key(request: Request) -> str:
        """Every write endpoint needs a configured X-API-Key once the service has keys. Returns the key
        to rate limit by; without configured keys the header proves nothing, so all callers share one."""
        keys = plat().settings.api_keys
        if not keys:
            return "anonymous"
        key = request.headers.get("x-api-key") or ""
        # As bytes: compare_digest refuses text with characters outside ASCII.
        if not any(hmac.compare_digest(key.encode(), k.encode()) for k in keys):
            raise HTTPException(401, "unknown or missing X-API-Key")
        return key

    @app.post("/v1/traces")
    async def ingest(request: Request) -> JSONResponse:
        p = plat()
        key = require_key(request)
        allowed, retry_after = await run_in_threadpool(p.rate_limiter.allow, key)
        if not allowed:
            p.metrics.rate_limited.inc()
            log.warning("ingest rate limited", extra={"retry_after_s": retry_after})
            return JSONResponse({"detail": "rate limit exceeded"}, status_code=429, headers={"Retry-After": str(retry_after)})
        body = await _body(request, p.settings.max_body_bytes)
        try:
            result = await run_in_threadpool(lambda: p.ingest.ingest_batch(_json(body)))
        except BatchTooLarge as exc:
            raise HTTPException(413, str(exc)) from exc
        except BadBatch as exc:
            raise HTTPException(400, str(exc)) from exc
        return JSONResponse(result.to_dict())

    # ------------------------------------------------------------ traces

    @app.get("/v1/traces")
    def traces(
        route: str | None = None,
        app_name: str | None = Query(None, alias="app"),
        model: str | None = None,
        status: str | None = None,
        min_latency_ms: float | None = Query(None, allow_inf_nan=False),
        limit: int = Query(50, ge=1, le=500),
    ) -> dict[str, Any]:
        if status is not None and status not in ("OK", "ERROR"):
            raise HTTPException(400, "status must be OK or ERROR")
        return list_traces(plat().store, TraceFilter(route, app_name, model, status, min_latency_ms, limit))

    @app.get("/v1/traces/{trace_id}")
    def trace(trace_id: str) -> dict[str, Any]:
        detail = trace_detail(plat().store, trace_id)
        if detail is None:
            raise HTTPException(404, f"trace {trace_id} not found")
        return detail

    # ------------------------------------------------------------ metrics

    @app.get("/v1/metrics/summary")
    def summary(window: str = "1h", group_by: str = "model", end: str | None = None) -> dict[str, Any]:
        try:
            return metrics_summary(plat().store, window, group_by, _time(end, "end"), now=plat().clock())
        except (ValueError, OverflowError) as exc:  # the window would begin before the year 1
            raise HTTPException(400, str(exc)) from exc

    # ------------------------------------------------------------ alerts

    @app.get("/v1/alerts")
    def alerts(state: str | None = None, rule: str | None = None) -> dict[str, Any]:
        if state is not None and state not in ("pending", "firing", "resolved"):
            raise HTTPException(400, "state must be pending, firing or resolved")
        return {"alerts": [alert_dict(a) for a in plat().store.list_alerts(state, rule)]}

    @app.post("/v1/alerts/evaluate")
    def evaluate(request: Request, at: str | None = None) -> dict[str, Any]:
        require_key(request)
        return plat().alerts.evaluate(_time(at, "at"))

    # ------------------------------------------------------------ offline runs

    @app.post("/v1/offline/runs", status_code=201)
    async def save_run(request: Request) -> dict[str, Any]:
        require_key(request)
        body = await _body(request, plat().settings.max_body_bytes)
        return await run_in_threadpool(store_run, body)

    def store_run(body: bytes) -> dict[str, Any]:
        report = _json(body)
        required = ("run_id", "dataset", "variant", "model", "created_at", "summary", "items")
        if not isinstance(report, dict) or any(k not in report for k in required):
            raise HTTPException(400, "an offline run report needs " + ", ".join(required))
        if not isinstance(report["summary"], dict) or not isinstance(report["items"], list):
            raise HTTPException(400, "summary must be an object and items a list")
        run_id = report["run_id"]
        if not isinstance(run_id, str) or not 0 < len(run_id) <= MAX_RUN_ID:
            raise HTTPException(400, f"run_id must be a text of 1 to {MAX_RUN_ID} characters")
        reason = unstorable(report)
        if reason:
            raise HTTPException(400, f"the report {reason}")
        if not isinstance(report["created_at"], str):
            raise HTTPException(400, "created_at must be an ISO-8601 time")
        _time(report["created_at"], "created_at")
        plat().store.save_run(report)
        log.info("offline run stored", extra={"run_id": run_id})
        return {"run_id": run_id}

    @app.get("/v1/offline/runs")
    def runs() -> dict[str, Any]:
        return {"runs": plat().store.list_runs()}

    @app.get("/v1/offline/runs/{run_id}")
    def run(run_id: str) -> dict[str, Any]:
        report = plat().store.get_run(run_id)
        if report is None:
            raise HTTPException(404, f"run {run_id} not found")
        return report

    @app.get("/v1/offline/compare")
    def compare(baseline: str, candidate: str) -> dict[str, Any]:
        store = plat().store
        b, c = store.get_run(baseline), store.get_run(candidate)
        missing = [name for name, r in ((baseline, b), (candidate, c)) if r is None]
        if missing:
            raise HTTPException(404, "run not found: " + ", ".join(missing))
        try:
            return gate(b, c, plat().shared.gate)  # type: ignore[arg-type]
        except GateInputError as exc:
            raise HTTPException(422, str(exc)) from exc

    # ------------------------------------------------------------ health

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:  # on the event loop: every worker thread may be waiting for the store
        return {"status": "ok", "version": __version__}

    @app.get("/readyz")
    def readyz() -> JSONResponse:
        p = plat()
        checks = p.readiness()
        ok = checks["store"]
        return JSONResponse(
            {"status": "ready" if ok else "not ready", "checks": checks, **p.settings.describe()},
            status_code=200 if ok else 503,
        )

    @app.get("/metrics")
    def metrics() -> Response:
        p = plat()
        p.outbox_pending()  # sets the gauge; the other metrics are served without the store
        return Response(generate_latest(p.metrics.registry), media_type=CONTENT_TYPE_LATEST)

    return app
