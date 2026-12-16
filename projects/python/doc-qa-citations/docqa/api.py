"""FastAPI service: upload documents, search and ask with citations."""

from __future__ import annotations

import hmac
import logging
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, File, Header, HTTPException, UploadFile
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, Field

from . import __version__
from .config import Settings
from .ingest import IngestError
from .service import DocQA

logger = logging.getLogger(__name__)


class SearchRequest(BaseModel):
    query: str = Field(min_length=1, max_length=2000)
    mode: Literal["bm25", "vector", "hybrid"] = "hybrid"
    k: int = Field(default=5, ge=1, le=50)


class AskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    k: int | None = Field(default=None, ge=1, le=20, description="passages given to the generator")


def create_app(settings: Settings | None = None, qa: DocQA | None = None) -> FastAPI:
    settings = settings or (qa.settings if qa else Settings.from_env())
    qa = qa or DocQA(settings)
    app = FastAPI(title="Document QA with citations", version=__version__)
    app.state.qa = qa
    max_bytes = int(settings.max_upload_mb * 1024 * 1024)

    def require_api_key(x_api_key: Annotated[str | None, Header()] = None) -> None:
        if not settings.api_key:
            raise HTTPException(503, "uploads disabled: set DOCQA_API_KEY to enable them")
        if not x_api_key or not hmac.compare_digest(x_api_key.encode(), settings.api_key.encode()):
            raise HTTPException(401, "missing or invalid X-API-Key")

    @app.get("/health")
    def health() -> dict:
        return qa.health()

    @app.post("/documents", dependencies=[Depends(require_api_key)], status_code=201)
    async def upload(file: Annotated[UploadFile, File()]) -> dict:
        data = await file.read(max_bytes + 1)
        if len(data) > max_bytes:
            raise HTTPException(413, f"file larger than {settings.max_upload_mb:g} MB")
        try:
            result = await run_in_threadpool(qa.ingest_bytes, data, file.filename or "upload")
        except IngestError as exc:
            status = 415 if "unsupported file type" in str(exc) else 422
            raise HTTPException(status, str(exc)) from exc
        return result.to_dict()

    @app.get("/documents")
    def documents() -> dict:
        return {"documents": [d.to_dict() for d in qa.store.list_documents()]}

    @app.post("/search")
    def search(body: SearchRequest) -> dict:
        hits = qa.search(body.query, body.mode, body.k)
        return {"query": body.query, "mode": body.mode, "results": [h.to_dict() for h in hits]}

    @app.post("/ask")
    def ask(body: AskRequest) -> dict:
        return qa.ask(body.question, body.k).to_dict()

    return app


def get_app() -> FastAPI:
    """Factory for ``uvicorn --factory docqa.api:get_app``."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    return create_app()
