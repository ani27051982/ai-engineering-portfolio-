# Author: Animesh Kumar Dubey

"""HTTP API (FastAPI).

POST /ask         {"question"}: SQL, result rows, summary, chart, assumptions, definitions
GET  /schema      the semantic layer (tables, columns, joins, metrics, definitions), index
                  counts, warehouse data version and row counts
POST /feedback    {"query_id", "rating": up|down, "corrected_sql"?, "comment"?}
GET  /history     the caller's recent questions from the query log
GET  /evaluation  the newest evaluation report
GET  /healthz /readyz /metrics

Authentication: with SQLAGENT_API_KEYS set ("key=West,key2=*"), every data endpoint needs
X-API-Key, and the key decides the tenant (store region) whose rows the SQL guard lets
through; "*" sees every region. Without keys (local development only) the optional
X-Tenant header picks a region. X-User-Id names the user for history, feedback and the
per-user rate limit. Every route is also served under API_PATH_PREFIX (default /api), so
an ingress can forward /api/... unchanged.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import re
from pathlib import Path
from typing import Any, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from .cache import ask_key
from .runtime import Runtime

logger = logging.getLogger(__name__)
_USER_RE = re.compile(r"^[A-Za-z0-9._@:-]{1,100}$")


class AskIn(BaseModel):
    question: str = Field(min_length=3, max_length=1000)


class FeedbackIn(BaseModel):
    query_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    rating: Literal["up", "down"]
    corrected_sql: str | None = Field(default=None, max_length=8000)
    comment: str | None = Field(default=None, max_length=2000)


class Caller(BaseModel):
    user_id: str
    tenant: str | None
    authenticated: bool


def create_app(runtime: Runtime | None = None) -> FastAPI:
    rt = runtime or Runtime.build()
    reg = rt.registry
    app = FastAPI(title="Text-to-SQL analytics agent", version="0.1.0")
    app.state.runtime = rt
    prefix = rt.settings.path_prefix

    @app.middleware("http")
    async def strip_prefix(request: Request, call_next: Any) -> Any:
        path = request.scope["path"]
        if prefix and (path == prefix or path.startswith(prefix + "/")):
            request.scope["path"] = path[len(prefix) :] or "/"
        return await call_next(request)

    def caller(
        x_api_key: str | None = Header(default=None),
        x_user_id: str | None = Header(default=None),
        x_tenant: str | None = Header(default=None),
    ) -> Caller:
        keys = rt.settings.api_keys
        tenant: str | None
        if keys:
            match = next((k for k in keys if x_api_key and hmac.compare_digest(x_api_key, k)), None)
            if match is None:
                raise HTTPException(401, "missing or invalid X-API-Key")
            tenant = keys[match]
            default_user = "key-" + hashlib.sha256(match.encode()).hexdigest()[:10]
        else:
            tenant = x_tenant or None
            default_user = "anonymous"
        if tenant is not None and tenant not in rt.layer.regions:
            raise HTTPException(400, f"unknown tenant {tenant!r}; use one of {', '.join(rt.layer.regions)}")
        user = x_user_id or default_user
        if not _USER_RE.match(user):
            raise HTTPException(400, "X-User-Id may contain letters, digits and . _ @ : - (at most 100)")
        return Caller(user_id=user, tenant=tenant, authenticated=bool(keys))

    def rate_limited(response: Response, who: Caller = Depends(caller)) -> Caller:
        decision = rt.rate_limiter.check(f"user:{who.user_id}")
        if decision.limit:
            response.headers["X-RateLimit-Limit"] = str(decision.limit)
            response.headers["X-RateLimit-Remaining"] = str(decision.remaining)
        if not decision.allowed:
            reg.inc("sql_rate_limited_total")
            raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": str(decision.retry_after_s)})
        return who

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> JSONResponse:
        counts = rt.index.counts()
        checks = {
            "warehouse": rt.executor.ping(),
            "store": rt.store.ping(),
            "index": bool(counts),
            "cache": rt.cache.ping(),
        }
        ready = checks["warehouse"] and checks["store"] and checks["index"]  # the cache fails open
        info = rt.executor.info() if checks["warehouse"] else None
        body = {
            "ready": ready,
            "checks": checks,
            "warehouse_backend": rt.executor.backend,
            "data_version": info.data_version if info else None,
            "generator": rt.agent.generator.name,
            "is_stand_in": rt.agent.generator.is_stand_in,
            "embedder": getattr(rt.embedder, "name", ""),
            "events": rt.events.backend,
            "store": rt.store.backend,
            "index": {"backend": rt.index.backend, "documents": counts},
            "auth": "api_keys" if rt.settings.api_keys else "open (development)",
        }
        return JSONResponse(body, status_code=200 if ready else 503)

    @app.get("/metrics")
    def metrics() -> PlainTextResponse:
        usage = rt.meter.snapshot()
        reg.set("sql_llm_tokens_total", float(usage["prompt_tokens"]), {"kind": "prompt"})
        reg.set("sql_llm_tokens_total", float(usage["completion_tokens"]), {"kind": "completion"})
        return PlainTextResponse(reg.render(), media_type="text/plain; version=0.0.4")

    @app.post("/ask")
    def ask(body: AskIn, who: Caller = Depends(rate_limited)) -> dict[str, Any]:
        result = rt.agent.ask(body.question, user_id=who.user_id, tenant=who.tenant)
        return result.to_dict()

    @app.get("/schema")
    def schema(who: Caller = Depends(caller)) -> dict[str, Any]:
        info = rt.executor.info()
        out = rt.layer.to_dict()
        out["warehouse"] = {
            "backend": rt.executor.backend,
            "data_version": info.data_version,
            "row_counts": info.row_counts,
            "loaded_at": info.loaded_at,
        }
        out["values"] = {f"{t}.{c}": v for (t, c), v in rt.values.items()}
        out["index"] = rt.index.counts()
        out["examples"] = [{"id": e.example_id, "question": e.question, "sql": e.sql} for e in rt.examples]
        out["tenant"] = who.tenant
        return out

    @app.post("/feedback", status_code=202)
    def feedback(body: FeedbackIn, response: Response, who: Caller = Depends(rate_limited)) -> dict[str, Any]:
        raw = rt.cache.get(ask_key(body.query_id))
        if raw is None:
            raise HTTPException(404, "unknown or expired query_id")
        asked = json.loads(raw)
        if asked["user_id"] != who.user_id:
            raise HTTPException(403, "feedback can only be given on your own questions")
        event = rt.feedback_event(
            body.query_id,
            who.user_id,
            body.rating,
            corrected_sql=body.corrected_sql,
            comment=body.comment,
            question=asked["question"],
            sql=asked.get("sql"),
            tenant=who.tenant,
        )
        try:
            rt.events.feedback_submitted(event)
        except Exception as exc:
            reg.inc("sql_events_failed_total", labels={"topic": "feedback"})
            logger.warning("feedback event failed: %s", exc)
            raise HTTPException(503, "feedback could not be recorded; try again") from exc
        reg.inc("sql_feedback_total", labels={"rating": body.rating})
        if rt.events.backend == "direct":
            response.status_code = 201
        return {
            "event_id": event["event_id"],
            "query_id": body.query_id,
            "rating": body.rating,
            "delivery": rt.events.backend,
        }

    @app.get("/history")
    def history(limit: int = 50, who: Caller = Depends(caller)) -> dict[str, Any]:
        limit = max(1, min(limit, 200))
        rows = rt.store.history(who.user_id, limit, tenant=who.tenant if who.authenticated else None)
        return {"user_id": who.user_id, "items": [r.to_dict() for r in rows]}

    @app.get("/evaluation")
    def evaluation(who: Caller = Depends(caller)) -> dict[str, Any]:
        run = rt.store.latest_eval_run()
        if run is not None:
            return {"source": "store", "run_id": run.run_id, "created_at": run.created_at, **run.report}
        path = Path(rt.settings.eval_report_path)
        if path.exists():
            return {"source": "file", **json.loads(path.read_text(encoding="utf-8"))}
        raise HTTPException(404, "no evaluation has been run yet: python -m sqlagent eval")

    return app


def app_from_env() -> FastAPI:  # uvicorn --factory sqlagent.api:app_from_env
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    return create_app()
