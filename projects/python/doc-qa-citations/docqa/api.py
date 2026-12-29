# Author: Animesh Kumar Dubey

"""FastAPI service: upload documents, search and ask with citations."""

from __future__ import annotations

import hmac
import logging
import time
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, File, Header, HTTPException, Request, Response, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from . import __version__
from .cache import key_id
from .config import Settings
from .embeddings import EmbeddingError
from .events.clients import EventClients
from .ingest import SUPPORTED, IngestError, content_hash
from .llm import LLMError
from .outage import is_outage
from .retrieval import MODES
from .service import DocQA
from .store import EmbedderMismatch, open_blob_store, store_errors
from .text import storable

logger = logging.getLogger(__name__)


ModeName = Literal["bm25", "vector", "hybrid", "pg", "pg-fts", "pg-vector"]
assert set(ModeName.__args__) == set(MODES)  # type: ignore[attr-defined]


class SearchRequest(BaseModel):
    query: str = Field(min_length=1, max_length=2000)
    mode: ModeName = "hybrid"
    k: int = Field(default=5, ge=1, le=50)


class AskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    k: int | None = Field(default=None, ge=1, le=20, description="passages given to the generator")
    mode: ModeName | None = Field(default=None, description="retrieval mode; default ASK_MODE")


RequestId = Annotated[str | None, Header(alias="X-Request-ID", max_length=128)]

MAX_JSON_BYTES = 64 * 1024  # a question of 2000 characters, each escaped, is about 24 KB
FORM_OVERHEAD_BYTES = 1024 * 1024  # what a multipart body may add to the file itself
MAX_FILENAME_CHARS = 255  # also the limit in schemas/document.uploaded.v1.json


class RequestGate:
    """Runs before a request body is read: FastAPI spools a whole upload to disk, and reads a
    whole JSON body into memory, before it calls a dependency or validates anything.

    An upload without a valid key is refused unread. A body over its limit is refused by its
    Content-Length, or as soon as that much has arrived. The rate limit headers that an upload
    earned (``scope["state"]["rate_headers"]``) go on whatever answer it gets.
    """

    def __init__(self, app: ASGIApp, check_key: Callable[[str | None], str],
                 max_upload_bytes: int) -> None:
        self.app = app
        self.check_key = check_key
        self.max_upload_bytes = max_upload_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["method"] in ("GET", "HEAD"):
            await self.app(scope, receive, send)
            return
        headers = dict(scope["headers"])
        limit = MAX_JSON_BYTES
        try:
            if scope["path"].rstrip("/").endswith("/documents"):
                key = headers.get(b"x-api-key")
                self.check_key(None if key is None else key.decode("latin-1"))
                limit = self.max_upload_bytes + FORM_OVERHEAD_BYTES
            declared = headers.get(b"content-length", b"")
            if declared.isdigit() and int(declared[:20]) > limit:
                raise _too_large(limit)
        except HTTPException as exc:
            await JSONResponse({"detail": exc.detail}, exc.status_code)(scope, receive, send)
            return
        received = 0

        async def limited() -> Message:
            nonlocal received
            message = await receive()
            received += len(message.get("body", b""))
            if received > limit:
                raise _too_large(limit)  # FastAPI answers with it
            return message

        async def with_rate_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                earned = scope.get("state", {}).get("rate_headers", {})
                message["headers"] = [*message.get("headers", []), *(
                    (k.lower().encode(), v.encode()) for k, v in earned.items())]
            await send(message)

        await self.app(scope, limited, with_rate_headers)


def _too_large(limit: int) -> HTTPException:
    return HTTPException(413, f"the request body is larger than {limit} bytes")


def create_app(settings: Settings | None = None, qa: DocQA | None = None,
               events: EventClients | None = None) -> FastAPI:
    settings = settings or (qa.settings if qa else Settings.from_env())
    qa = qa or DocQA(settings)
    events = events or EventClients.from_settings(settings)
    blobs = open_blob_store(settings, qa.store)  # Postgres rows or a shared folder

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        # Graceful shutdown: flush queued analytics events and close the producers.
        await run_in_threadpool(events.close)

    app = FastAPI(title="Document QA with citations", version=__version__, lifespan=lifespan)
    app.state.qa = qa
    app.state.events = events
    max_bytes = int(settings.max_upload_mb * 1024 * 1024)

    api_keys = [k.encode() for k in settings.api_keys()]

    def check_api_key(x_api_key: str | None) -> str:
        """Returns a short id of the matching key (for the per key rate limit)."""
        if not api_keys:
            raise HTTPException(503, "uploads disabled: set DOCQA_API_KEY to enable them")
        given = (x_api_key or "").encode()
        # Compare with every key, in constant time, so timing says nothing about which.
        matches = [hmac.compare_digest(given, k) for k in api_keys]
        if not x_api_key or not any(matches):
            raise HTTPException(401, "missing or invalid X-API-Key")
        return key_id(x_api_key)

    def require_api_key(x_api_key: Annotated[str | None, Header()] = None) -> str:
        return check_api_key(x_api_key)

    app.add_middleware(RequestGate, check_key=check_api_key, max_upload_bytes=max_bytes)

    def unavailable(what: str) -> Callable[[Request, Exception], JSONResponse]:
        """503 with a fixed text: the details of a provider or database go to the log only."""
        def handler(request: Request, exc: Exception) -> JSONResponse:
            logger.error("%s %s: %s: %s", request.method, request.url.path, what, exc)
            return JSONResponse({"detail": f"{what}; try again later"}, 503,
                                {"Retry-After": "5"})
        return handler

    store_unavailable = unavailable("the database is not available")

    def store_failed(request: Request, exc: Exception) -> JSONResponse:
        if is_outage(exc):
            return store_unavailable(request, exc)
        logger.error("%s %s failed", request.method, request.url.path, exc_info=exc)
        return JSONResponse({"detail": "internal error"}, 500)

    app.add_exception_handler(LLMError, unavailable(
        "the answer model is unavailable or gave no usable answer"))
    app.add_exception_handler(EmbeddingError, unavailable("the embedding model is unavailable"))
    app.add_exception_handler(EmbedderMismatch, unavailable(
        "the stored vectors come from another embedder than this process uses; restart it"))
    for error in store_errors():
        app.add_exception_handler(error, store_failed)

    # A default value, not Annotated: the annotation is a string here and cannot name
    # the local function.
    def upload_rate_limit(request: Request, key: str = Depends(require_api_key)) -> None:
        """UPLOAD_RATE_LIMIT uploads per UPLOAD_RATE_WINDOW_S per API key, counted in
        Redis so every API replica shares the budget. No Redis: no limit."""
        if qa.cache is None or settings.upload_rate_limit <= 0:
            return
        decision = qa.cache.hit_rate_limit("upload", key, settings.upload_rate_limit,
                                           settings.upload_rate_window_s)
        request.state.rate_headers = {"X-RateLimit-Limit": str(decision.limit),
                                      "X-RateLimit-Remaining": str(decision.remaining)}
        if not decision.allowed:
            raise HTTPException(429, "upload rate limit exceeded for this API key",
                                headers={"Retry-After": str(decision.retry_after_s)})

    @app.get("/livez")
    async def livez() -> dict:
        """Liveness: the process answers. Readiness (/health) also needs the store. Needs no
        worker thread, which requests that wait for the database could all be holding."""
        return {"status": "ok"}

    @app.get("/health")
    def health() -> dict:
        body = qa.health()
        body["modes"] = list(qa.retriever.modes())  # what /search and /ask accept here
        body["cache"] = None if qa.cache is None else {
            "redis": qa.cache.ping(), **qa.cache.stats(),
            "upload_rate_limit": f"{settings.upload_rate_limit}/{settings.upload_rate_window_s}s"}
        body["ingest_mode"] = "kafka" if events.kafka_ingest else "sync"
        if events.kafka_ingest:
            body["ingest_jobs"] = qa.store.job_counts()
        body["events"] = events.stats()
        return body

    def enqueue(data: bytes, filename: str, correlation_id: str) -> JSONResponse:
        """Kafka mode: store the bytes, publish document.uploaded, answer 202."""
        suffix = Path(filename).suffix.lower()
        if suffix not in SUPPORTED:
            raise HTTPException(415, f"unsupported file type {suffix or '(none)'}; "
                                     "use .pdf, .md or .txt")
        if not data:
            raise HTTPException(422, "empty file")
        sha256 = content_hash(data)
        doc_id = sha256[:16]
        found = qa.find_stored(sha256, filename)
        if found is not None:  # same bytes already ingested: nothing to do
            return JSONResponse({"status": "ingested", **found.to_dict()})
        # Also when a job says "queued": its event may never have been published (the process
        # died) or may be lost. The worker skips what it has already ingested.
        blobs.put(data)
        # Queued before publishing, so a fast worker's "ingested" is never overwritten.
        qa.store.queue_job(doc_id, sha256, Path(filename).name, correlation_id)
        try:
            delivery = events.publish_uploaded(
                document_id=doc_id, sha256=sha256, filename=Path(filename).name,
                content_type=SUPPORTED[suffix], size_bytes=len(data),
                correlation_id=correlation_id)
        except Exception as exc:
            logger.error("document.uploaded for %s not published: %s", doc_id, exc)
            qa.store.finish_job(doc_id, sha256, Path(filename).name, "failed", 0,
                                error=f"not published to Kafka: {exc}"[:1000])
            raise HTTPException(503, "the event bus is unavailable; the upload was not "
                                     "queued, retry later") from exc
        body = qa.store.get_job(doc_id).to_dict()  # type: ignore[union-attr]
        body["event"] = {"topic": delivery.topic, "partition": delivery.partition,
                         "offset": delivery.offset}
        return JSONResponse(body, status_code=202, headers={"Location": f"/documents/{doc_id}"})

    @app.post("/documents", dependencies=[Depends(upload_rate_limit)], status_code=201,
              response_model=None)
    async def upload(file: Annotated[UploadFile, File()],
                     x_request_id: RequestId = None) -> dict | JSONResponse:
        data = await file.read(max_bytes + 1)
        if len(data) > max_bytes:
            raise HTTPException(413, f"file larger than {settings.max_upload_mb:g} MB")
        filename = Path(file.filename or "upload").name
        if len(filename) > MAX_FILENAME_CHARS or filename != storable(filename):
            raise HTTPException(422, f"the file name must have at most {MAX_FILENAME_CHARS} "
                                     "characters and no NUL")
        if events.kafka_ingest:
            correlation_id = x_request_id or uuid.uuid4().hex
            return await run_in_threadpool(enqueue, data, filename, correlation_id)
        try:
            result = await run_in_threadpool(qa.ingest_bytes, data, filename)
        except IngestError as exc:
            status = 415 if "unsupported file type" in str(exc) else 422
            raise HTTPException(status, str(exc)) from exc
        return result.to_dict()

    def _document_entries() -> list[dict]:
        docs = {d.id: {**d.to_dict(), "status": "ingested"} for d in qa.store.list_documents()}
        pending = [j.to_dict() for j in qa.store.list_jobs()
                   if j.doc_id not in docs and j.status != "ingested"]
        return list(docs.values()) + pending

    @app.get("/documents")
    def documents() -> dict:
        return {"documents": _document_entries()}

    @app.get("/documents/{doc_id}")
    def document(doc_id: str) -> dict:
        doc = qa.store.get_document(doc_id)
        if doc is not None:
            return {**doc.to_dict(), "status": "ingested"}
        job = qa.store.get_job(doc_id)
        if job is not None and job.status == "ingested":
            doc = qa.store.get_document(doc_id)  # the worker may have finished in between
            if doc is not None:
                return {**doc.to_dict(), "status": "ingested"}
            return {**job.to_dict(), "status": "replaced"}  # by a newer version of the file
        if job is not None:
            return job.to_dict()
        raise HTTPException(404, f"no document or upload with id {doc_id}")

    def check_mode(mode: str | None) -> None:
        if mode is not None and mode not in qa.retriever.modes():
            raise HTTPException(400, f"mode {mode} needs PostgreSQL (DATABASE_URL); "
                                     f"available: {', '.join(qa.retriever.modes())}")

    @app.post("/search")
    def search(body: SearchRequest) -> dict:
        check_mode(body.mode)
        hits = qa.search(body.query, body.mode, body.k)
        return {"query": body.query, "mode": body.mode, "results": [h.to_dict() for h in hits]}

    @app.post("/ask")
    def ask(body: AskRequest, response: Response, x_request_id: RequestId = None) -> dict:
        check_mode(body.mode)
        started = time.perf_counter()
        answer, cache_hit = qa.ask_cached(body.question, body.k, body.mode)
        latency_ms = (time.perf_counter() - started) * 1000
        correlation_id = x_request_id or uuid.uuid4().hex
        response.headers["X-Request-ID"] = correlation_id
        if qa.cache is not None:
            response.headers["X-Cache"] = "hit" if cache_hit else "miss"
        # never raises or blocks
        events.publish_question(answer, latency_ms, correlation_id,
                                cache_hit if qa.cache is not None else None)
        return answer

    return app


def get_app() -> FastAPI:
    """Factory for ``uvicorn --factory docqa.api:get_app``."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    return create_app()
