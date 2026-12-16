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
from .blobs import BlobStore
from .config import Settings
from .events.clients import EventClients
from .ingest import SUPPORTED, IngestError, content_hash
from .service import DocQA

logger = logging.getLogger(__name__)


class SearchRequest(BaseModel):
    query: str = Field(min_length=1, max_length=2000)
    mode: Literal["bm25", "vector", "hybrid"] = "hybrid"
    k: int = Field(default=5, ge=1, le=50)


class AskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    k: int | None = Field(default=None, ge=1, le=20, description="passages given to the generator")


RequestId = Annotated[str | None, Header(alias="X-Request-ID", max_length=128)]


def create_app(settings: Settings | None = None, qa: DocQA | None = None,
               events: EventClients | None = None) -> FastAPI:
    settings = settings or (qa.settings if qa else Settings.from_env())
    qa = qa or DocQA(settings)
    events = events or EventClients.from_settings(settings)
    blobs = BlobStore(settings.blob_dir)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        # Graceful shutdown: flush queued analytics events and close the producers.
        await run_in_threadpool(events.close)

    app = FastAPI(title="Document QA with citations", version=__version__, lifespan=lifespan)
    app.state.qa = qa
    app.state.events = events
    max_bytes = int(settings.max_upload_mb * 1024 * 1024)

    def require_api_key(x_api_key: Annotated[str | None, Header()] = None) -> None:
        if not settings.api_key:
            raise HTTPException(503, "uploads disabled: set DOCQA_API_KEY to enable them")
        if not x_api_key or not hmac.compare_digest(x_api_key.encode(), settings.api_key.encode()):
            raise HTTPException(401, "missing or invalid X-API-Key")

    @app.get("/health")
    def health() -> dict:
        body = qa.health()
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

    @app.post("/documents", dependencies=[Depends(require_api_key)], status_code=201,
              response_model=None)
    async def upload(file: Annotated[UploadFile, File()],
                     x_request_id: RequestId = None) -> dict | JSONResponse:
        data = await file.read(max_bytes + 1)
        if len(data) > max_bytes:
            raise HTTPException(413, f"file larger than {settings.max_upload_mb:g} MB")
        filename = file.filename or "upload"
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
        if job is not None:
            return job.to_dict()
        raise HTTPException(404, f"no document or upload with id {doc_id}")

    @app.post("/search")
    def search(body: SearchRequest) -> dict:
        hits = qa.search(body.query, body.mode, body.k)
        return {"query": body.query, "mode": body.mode, "results": [h.to_dict() for h in hits]}

    @app.post("/ask")
    def ask(body: AskRequest, response: Response, x_request_id: RequestId = None) -> dict:
        started = time.perf_counter()
        result = qa.ask(body.question, body.k)
        latency_ms = (time.perf_counter() - started) * 1000
        correlation_id = x_request_id or uuid.uuid4().hex
        response.headers["X-Request-ID"] = correlation_id
        events.publish_question(result, latency_ms, correlation_id)  # never raises or blocks
        return result.to_dict()

    return app


def get_app() -> FastAPI:
    """Factory for ``uvicorn --factory docqa.api:get_app``."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    return create_app()
