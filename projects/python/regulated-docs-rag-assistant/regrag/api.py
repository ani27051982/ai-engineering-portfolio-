# FastAPI application: ingest, documents and section text, search, ask, audit, statistics, the
# evaluation endpoint, health, readiness and Prometheus metrics.
#
# Author: Animesh Kumar Dubey

"""HTTP API. ``get_app()`` builds the app from the environment (uvicorn ``--factory``);
``create_app(assistant)`` is used by the tests.

POST /v1/ingest, POST /v1/eval/run and the audit reads need ``X-API-Key`` when REGRAG_API_KEY is
set; everything else is open to whoever can reach the API. POST /v1/ask is rate limited per valid
API key, or per client address without one (Redis when REDIS_URL is set, else in process).
Errors are ``{"detail": ...}`` and never repeat the input. Request bodies are limited to 1 MB.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Literal

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from . import __version__, logs
from .assistant import Assistant, AssistantError, ConflictError, UnavailableError
from .cache import LocalRateLimiter
from .config import load_settings
from .events import is_outage

log = logging.getLogger("regrag.api")

MAX_BODY_BYTES = 1024 * 1024
_CALLER_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")
_REQUEST_ID = re.compile(r"[0-9a-f]{32}")
_METHODS = frozenset(("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"))


class BodyLimit:
    """Refuses a request body above ``limit`` bytes with 413, by its Content-Length or, for a
    chunked body, as soon as the bytes that arrived exceed it."""

    def __init__(self, app, limit: int) -> None:
        self.app, self.limit = app, limit

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        length = dict(scope["headers"]).get(b"content-length", b"")
        too_big = length.isdigit() and int(length[:20]) > self.limit
        messages: list[dict] = []
        size = 0
        while not too_big:
            message = await receive()
            messages.append(message)
            size += len(message.get("body", b""))
            too_big = size > self.limit
            if message["type"] != "http.request" or not message.get("more_body"):
                break
        if too_big:
            detail = f"the request body is above {self.limit} bytes"
            await JSONResponse(status_code=413, content={"detail": detail})(scope, receive, send)
            return

        async def replay() -> dict:
            return messages.pop(0) if messages else await receive()

        await self.app(scope, replay, send)


class Body(BaseModel):
    # a misspelt field is an error, never a request that means something else
    model_config = ConfigDict(extra="forbid")


class IngestRequest(Body):
    document: str | None = Field(default=None, max_length=500_000,
                                 description="Markdown with front matter; omit to re-index CORPUS_DIR")
    filename: str = Field(default="upload.md", max_length=200, pattern=r"^[A-Za-z0-9._-]+$")

    @model_validator(mode="after")
    def filename_needs_a_document(self) -> IngestRequest:
        if self.document is None and "filename" in self.model_fields_set:
            raise ValueError("a filename needs a document")
        return self


class SearchRequest(Body):
    query: str = Field(min_length=1, max_length=2000)
    k: int = Field(default=10, ge=1, le=50)
    mode: Literal["hybrid", "bm25", "dense"] = "hybrid"
    as_of: date | None = None


class AskRequest(Body):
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
    ranking_note: str | None
    sentences: list[dict]
    removed_sentences: int
    citation_check: bool
    latency_ms: float
    mode: str
    as_of: str
    support: float | None
    generator: str
    corpus_version: str
    cache: str | None


class EvalRequest(Body):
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
    # readiness has threads of its own: slow model calls can hold every thread of the shared pool
    probes = ThreadPoolExecutor(max_workers=2, thread_name_prefix="readyz")

    # inside request_context, so that a refused body is counted and logged as well
    app.add_middleware(BodyLimit, limit=MAX_BODY_BYTES)

    @app.middleware("http")
    async def request_context(request: Request, call_next):
        # the caller's id only correlates log lines; audit and event ids are made by the server
        given = request.headers.get("x-request-id") or ""
        rid = given if _CALLER_ID.fullmatch(given) else uuid.uuid4().hex
        token = logs.request_id_var.set(rid)
        caller = logs.correlation_id_var.set(rid if rid == given else None)
        t0 = time.perf_counter()
        status = "500"  # when the handler raises, the server answers 500 after this function
        try:
            response = await call_next(request)
            status = str(response.status_code)
        finally:
            logs.correlation_id_var.reset(caller)
            logs.request_id_var.reset(token)
            path = getattr(request.scope.get("route"), "path", "unmatched")
            method = request.method if request.method in _METHODS else "OTHER"
            assistant.metrics.inc("regrag_http_requests_total", "HTTP requests", path=path,
                                  method=method, status=status)
            assistant.metrics.observe("regrag_http_latency_ms", (time.perf_counter() - t0) * 1000.0,
                                      "HTTP latency in milliseconds", path=path)
        response.headers.setdefault("x-request-id", rid)
        return response

    @app.exception_handler(AssistantError)
    async def bad_request(_request: Request, exc: AssistantError):
        return JSONResponse(status_code=409 if isinstance(exc, ConflictError) else 400, content={"detail": str(exc)})

    @app.exception_handler(RequestValidationError)
    async def invalid(_request: Request, exc: RequestValidationError):
        # where and what is wrong, without the value (it may hold personal data) and without the
        # name of an unknown field, which is input too
        errors = []
        for e in exc.errors():
            unknown = e["type"] == "extra_forbidden"
            errors.append({"type": e["type"], "loc": list(e["loc"][:-1] if unknown else e["loc"]),
                           "msg": "unknown field" if unknown else e["msg"]})
        return JSONResponse(status_code=422, content={"detail": errors})

    @app.exception_handler(UnavailableError)
    async def unavailable(_request: Request, exc: UnavailableError):
        return JSONResponse(status_code=503, content={"detail": str(exc)})

    @app.exception_handler(psycopg.Error)
    async def database_error(_request: Request, exc: psycopg.Error):
        log.error("database error", extra={"fields": {"error": type(exc).__name__, "sqlstate": exc.sqlstate}})
        if is_outage(exc):
            return JSONResponse(status_code=503, content={"detail": "the database could not be reached"})
        return JSONResponse(status_code=500, content={"detail": "internal error"})

    @app.exception_handler(Exception)
    async def internal_error(_request: Request, _exc: Exception):
        return JSONResponse(status_code=500, content={"detail": "internal error"})

    def valid_key(given: str | None) -> bool:
        # bytes, because compare_digest refuses text with other characters than ASCII
        return bool(given) and any(hmac.compare_digest(given.encode(), k.encode()) for k in settings.api_keys)

    def require_key(x_api_key: str | None = Header(default=None)) -> None:
        if settings.api_keys and not valid_key(x_api_key):
            raise HTTPException(status_code=401, detail="a valid X-API-Key header is required")

    # The three probes run on the event loop: /healthz and /metrics do no I/O, and must answer even
    # when every worker thread waits for a model or the database.
    @app.get("/healthz")
    async def healthz() -> dict:
        return assistant.health()

    @app.get("/readyz")
    async def readyz():
        ok, checks = await asyncio.get_running_loop().run_in_executor(probes, assistant.ready)
        return JSONResponse(status_code=200 if ok else 503, content={"ready": ok, "checks": checks})

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics() -> str:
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
        # only a configured key counts: an invented one per request would never reach the limit
        if valid_key(x_api_key):
            client = "key:" + hashlib.sha256(x_api_key.encode()).hexdigest()[:16]
        else:
            client = "ip:" + (request.client.host if request.client else "?")
        allowed, remaining = limiter.allow(client, settings.ask_rate_limit, settings.ask_rate_window_s)
        if not allowed:
            log.warning("ask rate limited", extra={"fields": {"client": client.split(":")[0]}})
            return JSONResponse(status_code=429, content={"detail": "rate limit exceeded"},
                                headers={"retry-after": str(settings.ask_rate_window_s)})
        result = assistant.ask(body.question, body.as_of, body.mode)
        return JSONResponse(content=result, headers={"x-request-id": result["request_id"],
                                                     "x-ratelimit-remaining": str(remaining)})

    @app.get("/v1/audit", dependencies=[Depends(require_key)])
    def recent_audit(limit: int = Query(default=20, ge=1, le=200)) -> list[dict]:
        return assistant.store.recent_audit(limit)

    @app.get("/v1/audit/{request_id}", dependencies=[Depends(require_key)])
    def audit(request_id: str) -> dict:
        rec = assistant.audit(request_id) if _REQUEST_ID.fullmatch(request_id) else None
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
