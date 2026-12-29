# Author: Animesh Kumar Dubey

"""HTTP API: alerts in, incidents out, a live trace over Server-Sent Events, human approvals.

POST /alerts                      202; sync mode opens the incident and runs the graph in the
                                  background, kafka mode publishes to ops.alert.fired
GET  /incidents                   recent incidents (?status=)
GET  /incidents/{id}              incident, latest run state, trace, pending approval
GET  /incidents/{id}/stream       the trace as Server-Sent Events until the run settles
POST /incidents/{id}/approvals    approve or reject one approval, named by its id (X-API-Key)
GET  /incidents/{id}/audit        the incident's audit entries and whether the chain verifies
GET  /scenarios                   simulated scenarios an alert can name (no expected outcome)
GET  /healthz, /readyz, /metrics

Only approvals need a key. A request body is at most 64 KB. While a store or the broker is down the
API answers 503 and has stored nothing, so the caller can send the same request again.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import threading
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any, Literal

import psycopg
import redis
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from .config import Settings
from .coord.coordination import LockBusy
from .engine.graph import END, RunInterrupted
from .models import Alert, StorableText
from .outage import is_outage
from .policy.audit import ChainVerifier, modified_entry
from .service import (
    RECOVER_EVERY_S,
    IncidentService,
    Platform,
    UnknownScenario,
    UnknownService,
)
from .store.base import ConflictError

log = logging.getLogger("incident_agents.api")

MAX_BODY_BYTES = 64 * 1024
Id = Annotated[str, Path(pattern=r"^[A-Za-z0-9_-]{1,64}$")]


class AlertIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    alert_id: StorableText | None = Field(default=None, min_length=4, max_length=64)
    service: str = Field(pattern=r"^[a-z0-9-]{1,64}$")
    signal: str = Field(pattern=r"^[a-z0-9_]{1,64}$")
    summary: StorableText = Field(min_length=1, max_length=500)
    value: float | None = Field(default=None, allow_inf_nan=False)
    scenario: str = Field(pattern=r"^[a-z0-9-]{1,80}$")


class ApprovalIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    approval_id: StorableText = Field(
        min_length=1, max_length=64, description="the approval the person looked at"
    )
    decision: Literal["approve", "reject"]
    approver: StorableText = Field(min_length=1, max_length=80)
    reason: StorableText = Field(min_length=3, max_length=500)


class BodyLimit:
    """Refuses a larger request body with 413 before it is parsed, without reading it to the end."""

    def __init__(self, app: Any, max_bytes: int = MAX_BODY_BYTES) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http" or scope["method"] not in {"POST", "PUT", "PATCH"}:
            await self.app(scope, receive, send)
            return
        messages, size = [], 0
        while True:
            message = await receive()
            messages.append(message)
            size += len(message.get("body", b""))
            if size > self.max_bytes:
                response = JSONResponse(
                    {"detail": f"the request body is larger than {self.max_bytes} bytes"}, 413
                )
                await response(scope, receive, send)
                return
            if message["type"] != "http.request" or not message.get("more_body"):
                break

        async def replay() -> Any:
            return messages.pop(0) if messages else await receive()

        await self.app(scope, replay, send)


class Metrics:
    """A few Prometheus counters and gauges, rendered in the text exposition format."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}

    def inc(self, name: str, value: float = 1.0, **labels: str) -> None:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self.counters[key] = self.counters.get(key, 0.0) + value

    def render(self, gauges: dict[str, dict[tuple[tuple[str, str], ...], float]]) -> str:
        lines = []
        with self._lock:
            items = sorted(self.counters.items())
        seen: set[str] = set()
        for (name, labels), value in items:
            if name not in seen:
                lines.append(f"# TYPE {name} counter")
                seen.add(name)
            lines.append(f"{name}{_labels(labels)} {value:g}")
        for name, series in gauges.items():
            lines.append(f"# TYPE {name} gauge")
            for labels, value in sorted(series.items()):
                lines.append(f"{name}{_labels(labels)} {value:g}")
        return "\n".join(lines) + "\n"


def _labels(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    return "{" + ",".join(f'{k}="{v}"' for k, v in labels) + "}"


def _key_id(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()[:8]


def create_app(platform: Platform | None = None, settings: Settings | None = None) -> FastAPI:
    settings = settings or (platform.settings if platform else Settings.from_env())
    platform = platform or Platform.from_settings(settings, update_index=True)
    service = IncidentService(platform)
    metrics = Metrics()
    audit_chain = ChainVerifier()

    def recover_loop() -> None:
        while not service.stop.is_set():
            service.recover()
            service.stop.wait(RECOVER_EVERY_S)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if settings.ingest_mode == "sync":
            # this process drives the runs, so it also resumes those that lost their driver (in
            # kafka mode the workers do)
            threading.Thread(target=recover_loop, daemon=True, name="recovery").start()
        yield
        service.stop.set()  # runs still in the background end at their next checkpoint
        await asyncio.to_thread(platform.publisher.flush, 5.0)

    app = FastAPI(title="incident-response-agents", version="0.1.0", lifespan=lifespan)
    app.add_middleware(BodyLimit)
    app.state.platform = platform
    app.state.service = service
    app.state.metrics = metrics

    def unavailable(request: Request, exc: Exception) -> JSONResponse:
        if not is_outage(exc):
            log.error("%s %s failed", request.method, request.url.path, exc_info=exc)
            return JSONResponse({"detail": "internal error"}, 500)
        log.warning("%s %s: %s", request.method, request.url.path, exc)
        return JSONResponse(
            {"detail": "a store is not reachable, try again"}, 503, {"Retry-After": "5"}
        )

    for error in (psycopg.Error, redis.RedisError):
        app.add_exception_handler(error, unavailable)

    def run_in_background(fn: Any, *args: Any) -> None:
        try:
            state = fn(*args)
            metrics.inc("agentops_runs_finished_total", status=getattr(state, "status", "unknown"))
        except (LockBusy, RunInterrupted):
            metrics.inc("agentops_runs_lock_busy_total")
        except Exception:  # the run is in the database; recovery resumes it
            log.exception("a run ended early")
            metrics.inc("agentops_runs_failed_total")

    @app.post("/alerts", status_code=202)
    def post_alert(body: AlertIn, background: BackgroundTasks) -> dict[str, Any]:
        fields = body.model_dump(exclude_none=True)
        alert = Alert(**fields)
        try:
            service.check_alert(alert)
        except (UnknownScenario, UnknownService) as exc:
            raise HTTPException(422, str(exc)) from exc
        metrics.inc("agentops_alerts_received_total", service=alert.service)
        if settings.ingest_mode == "kafka":
            try:
                platform.publisher.publish(
                    "alert.fired",
                    alert.service,
                    {"alert": alert.model_dump(mode="json")},
                    wait=True,
                )
            except Exception as exc:
                log.warning("alert %s was not published: %s", alert.alert_id, exc)
                raise HTTPException(503, "the alert was not accepted, send it again") from exc
            return {
                "alert_id": alert.alert_id,
                "outcome": "queued",
                "topic": settings.topic("alert.fired"),
            }
        result = service.handle_alert(alert, run=False)
        state = result.pop("state", None)
        if state is not None:
            background.add_task(run_in_background, service.run_state, state)
        return {"alert_id": alert.alert_id, **result}

    @app.get("/incidents")
    def list_incidents(
        status: str | None = Query(default=None, pattern=r"^[a-z_]{1,32}$"),
        limit: int = Query(default=50, ge=1, le=500),
    ) -> dict[str, Any]:
        rows = platform.store.list_incidents(status, limit)
        return {
            "incidents": [_incident_row(r) for r in rows],
            "counts": platform.store.status_counts(),  # of all incidents, not only these rows
        }

    @app.get("/incidents/{incident_id}")
    def get_incident(incident_id: Id) -> dict[str, Any]:
        row = platform.store.get_incident(incident_id)
        if row is None:
            raise HTTPException(404, "incident not found")
        run = service.latest_run(incident_id)
        state = service.state_of(incident_id)
        out: dict[str, Any] = {
            "incident": _incident_row(row),
            "run": _jsonable(run),
            "pending_approval": _jsonable(platform.store.pending_approval(incident_id)),
            "alerts": platform.store.alerts_for(incident_id),
        }
        if state is not None:
            out["state"] = state.model_dump(mode="json", exclude={"evidence"})
            out["evidence"] = [
                {
                    "id": e.id,
                    "tool": e.tool,
                    "agent": e.agent,
                    "args": e.args,
                    "summary": e.summary,
                    "signals": e.signals,
                    "flagged_injection": e.flagged_injection,
                }
                for e in state.evidence.values()
            ]
        if run:
            out["steps"] = _jsonable(platform.store.steps(run["id"]))
        return out

    @app.get("/incidents/{incident_id}/stream")
    async def stream(
        incident_id: Id,
        request: Request,
        poll_s: float = Query(default=0.5, ge=0.05, le=5.0),
        timeout_s: float = Query(default=300.0, ge=1.0, le=3600.0),
    ) -> StreamingResponse:
        if await asyncio.to_thread(platform.store.get_incident, incident_id) is None:
            raise HTTPException(404, "incident not found")

        async def events() -> AsyncIterator[str]:
            seq = 0
            started = time.monotonic()
            while time.monotonic() - started < timeout_s:
                if await request.is_disconnected():
                    return
                run = await asyncio.to_thread(service.latest_run, incident_id)
                if run is None:
                    await asyncio.sleep(poll_s)
                    continue
                steps = await asyncio.to_thread(platform.store.steps, run["id"], seq)
                for step in steps:
                    seq = step["seq"]
                    yield f"id: {seq}\nevent: step\ndata: {json.dumps(_jsonable(step))}\n\n"
                # a mitigated run is not over: the communicator still writes the postmortem
                if run["next_node"] == END or run["status"] == "awaiting_approval":
                    if not steps:
                        yield (f"event: end\ndata: {json.dumps({'status': run['status']})}\n\n")
                        return
                else:
                    yield ": keep-alive\n\n"
                await asyncio.sleep(poll_s)
            yield 'event: end\ndata: {"status": "timeout"}\n\n'

        return StreamingResponse(
            events(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"}
        )

    @app.post("/incidents/{incident_id}/approvals")
    def post_approval(
        incident_id: Id,
        body: ApprovalIn,
        background: BackgroundTasks,
        x_api_key: str | None = Header(default=None),
    ) -> dict[str, Any]:
        keys = settings.approver_api_keys
        if not keys:
            raise HTTPException(503, "approvals are disabled: set APPROVER_API_KEYS")
        given = (x_api_key or "").encode("latin-1", "replace")  # the bytes that were sent
        if not x_api_key or not any(hmac.compare_digest(given, k.encode()) for k in keys):
            raise HTTPException(401, "missing or invalid X-API-Key")
        if platform.store.get_incident(incident_id) is None:
            raise HTTPException(404, "incident not found")
        try:
            out = service.decide_approval(
                incident_id,
                body.decision,
                f"{body.approver} (key {_key_id(x_api_key)})",
                body.reason,
                approval_id=body.approval_id,
                resume=False,
            )
        except (LookupError, ConflictError) as exc:
            raise HTTPException(409, str(exc)) from exc
        metrics.inc("agentops_approvals_total", decision=body.decision)
        run_id = out["approval"]["run_id"]
        background.add_task(run_in_background, service.resume, run_id)
        return {"approval": _jsonable(out["approval"]), "resuming_run": run_id}

    @app.get("/incidents/{incident_id}/audit")
    def get_audit(incident_id: Id) -> dict[str, Any]:
        entries = platform.store.audit_entries(incident_id)
        ok, message = audit_chain.verify(platform.store)
        if ok and (entry := modified_entry(entries)):
            ok, message = False, f"entry {entry['seq']} was modified (hash mismatch)"
        return {"entries": _jsonable(entries), "chain_ok": ok, "chain_message": message}

    @app.get("/scenarios")
    def list_scenarios() -> dict[str, Any]:
        # What a client needs to fire a simulated alert. The fault, red herrings, injected
        # text and expected outcome stay on the server: they are the evaluation's answers.
        return {
            "scenarios": [
                {
                    "id": sc.id,
                    "title": sc.title,
                    "description": sc.description,
                    "tags": sc.tags,
                    "alert": sc.alert.model_dump(include={"service", "signal", "summary", "value"}),
                }
                for sc in sorted(platform.scenarios.values(), key=lambda sc: sc.id)
            ]
        }

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> JSONResponse:
        checks = {}
        for name, fn in (("store", platform.store.ping), ("coordination", platform.coord.ping)):
            try:
                checks[name] = bool(fn())
            except Exception:  # noqa: BLE001
                checks[name] = False
        # In kafka mode an alert is only published here, and reads need the store alone. Redis is
        # reported, but its outage must not take every API pod out of the load balancer.
        needed = ["store"] if settings.ingest_mode == "kafka" else list(checks)
        ok = all(checks[name] for name in needed)
        return JSONResponse(
            {
                "ready": ok,
                "checks": checks,
                "backends": {"store": platform.store.backend, "model": platform.model.name},
            },
            status_code=200 if ok else 503,
        )

    @app.get("/metrics", response_class=PlainTextResponse)
    def get_metrics() -> str:
        by_status: dict[tuple[tuple[str, str], ...], float] = {
            (("status", status),): float(n) for status, n in platform.store.status_counts().items()
        }
        published = {(("kind", k),): float(v) for k, v in platform.publisher.stats().items()}
        return metrics.render(
            {"agentops_incidents": by_status, "agentops_events_published": published}
        )

    return app


def _incident_row(row: dict[str, Any]) -> dict[str, Any]:
    keep = (
        "id",
        "scenario",
        "service",
        "signal",
        "title",
        "status",
        "severity",
        "duplicate_of",
        "hypothesis",
        "created_at",
        "updated_at",
        "closed_at",
    )
    return _jsonable({k: row.get(k) for k in keep})


def _jsonable(value: Any) -> Any:
    return json.loads(json.dumps(value, default=str)) if value is not None else None
