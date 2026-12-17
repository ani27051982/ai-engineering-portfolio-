# Author: Animesh Kumar Dubey

"""FastAPI service: upload documents, search and ask with citations."""

from __future__ import annotations

import hmac
import logging
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, File, Header, HTTPException, Response, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from . import __version__
from .cache import key_id
from .config import Settings
from .events.clients import EventClients
from .ingest import SUPPORTED, IngestError, content_hash
from .retrieval import MODES
from .service import DocQA
from .store import open_blob_store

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

    def require_api_key(x_api_key: Annotated[str | None, Header()] = None) -> str:
        """Returns a short id of the matching key (for the per key rate limit)."""
        if not api_keys:
            raise HTTPException(503, "uploads disabled: set DOCQA_API_KEY to enable them")
        given = (x_api_key or "").encode()
        # Compare with every key, in constant time, so timing says nothing about which.
        matches = [hmac.compare_digest(given, k) for k in api_keys]
        if not x_api_key or not any(matches):
            raise HTTPException(401, "missing or invalid X-API-Key")
        return key_id(x_api_key)

    # A default value, not Annotated: the annotation is a string here and cannot name
    # the local function.
    def upload_rate_limit(response: Response, key: str = Depends(require_api_key)) -> None:
        """UPLOAD_RATE_LIMIT uploads per UPLOAD_RATE_WINDOW_S per API key, counted in
        Redis so every API replica shares the budget. No Redis: no limit."""
        if qa.cache is None or settings.upload_rate_limit <= 0:
            return
        decision = qa.cache.hit_rate_limit("upload", key, settings.upload_rate_limit,
                                           settings.upload_rate_window_s)
        headers = {"X-RateLimit-Limit": str(decision.limit),
                   "X-RateLimit-Remaining": str(decision.remaining)}
        if not decision.allowed:
            raise HTTPException(429, "upload rate limit exceeded for this API key",
                                headers={**headers, "Retry-After": str(decision.retry_after_s)})
        response.headers.update(headers)

    @app.get("/livez")
    def livez() -> dict:
        """Liveness: the process answers. Readiness (/health) also needs the store."""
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
        existing = qa.store.get_document(doc_id)
        if existing is not None:  # same bytes already ingested: nothing to do
            return JSONResponse({"created": False, "status": "ingested", **existing.to_dict()})
        job = qa.store.get_job(doc_id)
        if job is not None and job.status == "queued":  # already on its way
            return JSONResponse(job.to_dict(), status_code=202,
                                headers={"Location": f"/documents/{doc_id}"})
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
    async def upload(file: Annotated[UploadFile, File()], response: Response,
                     x_request_id: RequestId = None) -> dict | JSONResponse:
        data = await file.read(max_bytes + 1)
        if len(data) > max_bytes:
            raise HTTPException(413, f"file larger than {settings.max_upload_mb:g} MB")
        filename = file.filename or "upload"
        if events.kafka_ingest:
            correlation_id = x_request_id or uuid.uuid4().hex
            reply = await run_in_threadpool(enqueue, data, filename, correlation_id)
            for name in ("X-RateLimit-Limit", "X-RateLimit-Remaining"):
                if name in response.headers:
                    reply.headers[name] = response.headers[name]
            return reply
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
