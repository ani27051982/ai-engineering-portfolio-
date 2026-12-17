# FastAPI application: ingest, documents and section text, search, ask, audit, statistics, the
# evaluation endpoint, health, readiness and Prometheus metrics.
#
# Author: Animesh Kumar Dubey

"""HTTP API. ``get_app()`` builds the app from the environment (uvicorn ``--factory``);
``create_app(assistant)`` is used by the tests.

Writes (POST /v1/ingest, POST /v1/eval/run) need ``X-API-Key`` when REGRAG_API_KEY is set.
POST /v1/ask is rate limited per API key, or per client address without one (Redis when
REDIS_URL is set, else in process).
"""

from __future__ import annotations

import hmac
import logging
import time
import uuid
from datetime import date
from typing import Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from . import __version__, logs
from .assistant import Assistant, AssistantError
from .cache import LocalRateLimiter
from .config import load_settings

log = logging.getLogger("regrag.api")


class IngestRequest(BaseModel):
    document: str | None = Field(default=None, max_length=500_000,
                                 description="Markdown with front matter; omit to re-index CORPUS_DIR")
    filename: str = Field(default="upload.md", max_length=200, pattern=r"^[A-Za-z0-9._-]+$")


class SearchRequest(BaseModel):
    query: str = Field(min_length=1, max_length=2000)
    k: int = Field(default=10, ge=1, le=50)
    mode: Literal["hybrid", "bm25", "dense"] = "hybrid"
    as_of: date | None = None


class AskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    as_of: date | None = None
    mode: Literal["hybrid", "bm25", "dense"] | None = None


class Citation(BaseModel):
    doc_id: str
    version: str
    section: str
    chunk_id: str
    title: str
    heading: str
    marker: str
    quote: str


class AskResponse(BaseModel):
    request_id: str
    answer: str
    citations: list[Citation]
    refused: bool
    refusal_reason: Literal["NO_EVIDENCE", "OUT_OF_SCOPE", "REQUIRES_PROFESSIONAL_ADVICE", "PII_DETECTED",
                            "UNSUPPORTED_ANSWER"] | None
    refusal_detail: str | None
    retrieval: list[dict]
    sentences: list[dict]
    latency_ms: float
    mode: str
    as_of: str
    support: float | None
    generator: str
    corpus_version: str
    cache: str | None


class EvalRequest(BaseModel):
    config: Literal["good", "degraded"] = "good"
    k: int = Field(default=5, ge=1, le=10)
    include_items: bool = True


def create_app(assistant: Assistant) -> FastAPI:
    settings = assistant.settings
    app = FastAPI(title="Regulated docs RAG assistant", version=__version__,
                  description="Hybrid retrieval over versioned policies, cited answers, structured refusals, "
                              "audit and an evaluation harness. Synthetic data of a fictional firm.")
    app.state.assistant = assistant
    limiter = assistant.cache if assistant.cache is not None else LocalRateLimiter()

    @app.middleware("http")
    async def request_context(request: Request, call_next):
        rid = request.headers.get("x-request-id") or uuid.uuid4().hex
        token = logs.request_id_var.set(rid[:64])
        t0 = time.perf_counter()
        try:
            response = await call_next(request)
        finally:
            logs.request_id_var.reset(token)
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        assistant.metrics.inc("regrag_http_requests_total", "HTTP requests", path=path,
                              method=request.method, status=str(response.status_code))
        assistant.metrics.observe("regrag_http_latency_ms", (time.perf_counter() - t0) * 1000.0,
                                  "HTTP latency in milliseconds", path=path)
        response.headers.setdefault("x-request-id", rid[:64])
        return response

    @app.exception_handler(AssistantError)
    async def bad_request(_request: Request, exc: AssistantError):
        return JSONResponse(status_code=400, content={"detail": str(exc)})

    def require_key(x_api_key: str | None = Header(default=None)) -> None:
        if not settings.api_keys:
            return
        if not x_api_key or not any(hmac.compare_digest(x_api_key, k) for k in settings.api_keys):
            raise HTTPException(status_code=401, detail="a valid X-API-Key header is required")

    @app.get("/healthz")
    def healthz() -> dict:
        return assistant.health()

    @app.get("/readyz")
    def readyz():
        ok, checks = assistant.ready()
        return JSONResponse(status_code=200 if ok else 503, content={"ready": ok, "checks": checks})

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics() -> str:
        return assistant.metrics.render()

    @app.post("/v1/ingest", dependencies=[Depends(require_key)])
    def ingest(body: IngestRequest | None = None):
        if body is None or body.document is None:
            return assistant.ingest_folder()
        result = assistant.ingest_text(body.document, body.filename)
        return JSONResponse(status_code=201 if result["created"] else 200, content=result)

    @app.get("/v1/documents")
    def documents(as_of: date | None = None) -> list[dict]:
        return assistant.documents(as_of)

    @app.get("/v1/documents/{doc_id}/versions/{version}/sections/{section}")
    def section(doc_id: str, version: str, section: str) -> dict:
        found = assistant.section_text(doc_id, version, section)
        if found is None:
            raise HTTPException(status_code=404, detail="no such document version or section")
        return found

    @app.post("/v1/search")
    def search(body: SearchRequest) -> dict:
        return assistant.search(body.query, body.k, body.mode, body.as_of)

    @app.post("/v1/ask", response_model=AskResponse)
    def ask(body: AskRequest, request: Request, x_api_key: str | None = Header(default=None)):
        client = "key:" + x_api_key[:8] if x_api_key else "ip:" + (request.client.host if request.client else "?")
        allowed, remaining = limiter.allow(client, settings.ask_rate_limit, settings.ask_rate_window_s)
        if not allowed:
            log.warning("ask rate limited", extra={"fields": {"client": client.split(":")[0]}})
            return JSONResponse(status_code=429, content={"detail": "rate limit exceeded"},
                                headers={"retry-after": str(settings.ask_rate_window_s)})
        result = assistant.ask(body.question, body.as_of, body.mode)
        return JSONResponse(content=result, headers={"x-request-id": result["request_id"],
                                                     "x-ratelimit-remaining": str(remaining)})

    @app.get("/v1/audit")
    def recent_audit(limit: int = Query(default=20, ge=1, le=200)) -> list[dict]:
        return assistant.store.recent_audit(limit)

    @app.get("/v1/audit/{request_id}")
    def audit(request_id: str) -> dict:
        rec = assistant.audit(request_id)
        if rec is None:
            raise HTTPException(status_code=404, detail="no audit record with that request id")
        return rec

    @app.get("/v1/stats")
    def stats() -> dict:
        return {"document_stats": assistant.store.doc_stats(), "refusal_stats": assistant.store.refusal_stats(),
                "events": "kafka" if assistant.events_enabled else "in-process"}

    @app.post("/v1/eval/run", dependencies=[Depends(require_key)])
    async def eval_run(body: EvalRequest | None = None) -> dict:
        from .evaluation import build_eval_assistant, evaluate, load_golden

        body = body or EvalRequest()

        def run() -> dict:
            # its own in-memory assistant: an evaluation never writes audit rows or events
            ev = build_eval_assistant(settings, body.config)
            return evaluate(ev, load_golden(settings.golden_path), profile=body.config, k=body.k,
                            include_items=body.include_items)

        report = await run_in_threadpool(run)
        mode = report["config"]["answer_mode"]
        log.info("evaluation run", extra={"fields": {"config": body.config,
                                                     "recall@5": report["retrieval"][mode]["recall@5"],
                                                     "refusal_recall": report["answers"]["refusal_recall"]}})
        return report

    return app


def get_app() -> FastAPI:
    settings = load_settings()
    logs.configure(settings.log_level, settings.log_format)
    assistant = Assistant.from_settings(settings)
    log.info("api started", extra={"fields": {k: v for k, v in assistant.health().items() if k != "cache"}})
    return create_app(assistant)
