# Author: Animesh Kumar Dubey

"""HTTP API (FastAPI).

POST /documents   store a markdown document; with Kafka, publish kg.document.ingested and
                  answer 202 (the extraction worker indexes it); without Kafka, index this
                  document in the request and answer 201 (200 when unchanged)
POST /index       {"mode": "full" | "incremental"}: index the stored documents
POST /query       {"question", "mode": auto|naive|local|global}: cited answer, entity path
GET  /entities        search entities by name or alias (?q=, ?type=, ?limit=), most connected first
GET  /entities/{id}   an entity with its relations, claims and communities
GET  /communities     communities with their report titles (optionally ?level=N)
GET  /communities/{id}  one community: its full report, members and child communities
GET  /evaluation      the last evaluation report written by `graphrag_kb eval` (KG_EVAL_REPORT), 404 if none
GET  /documents       stored documents and whether each is indexed at its current hash
GET  /healthz /readyz /metrics

A request body over MAX_BODY_BYTES is refused with 413 before it is parsed. When the database
or the model provider is away the answer is 503 or 502, not 500.
"""

from __future__ import annotations

import hmac
import json
import logging
import time
from collections.abc import Awaitable, Callable, MutableMapping
from dataclasses import asdict
from typing import Any, Literal

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from .cache import RateLimiter, answer_key
from .chunking import make_document
from .llm.base import LLMError
from .metrics import Registry, default_registry
from .outage import is_store_outage
from .runtime import Runtime, build_runtime

logger = logging.getLogger(__name__)

# the longest document (500,000 characters): JSON may escape one character as 12 bytes (\ud83d\ude80)
MAX_BODY_BYTES = 6_100_000

Message = MutableMapping[str, Any]


class BodyLimit:
    """ASGI middleware: reads the body up to the limit before the application sees it, so an
    oversized one never reaches the JSON parser, whatever its Content-Length says."""

    def __init__(self, app: Any, max_bytes: int = MAX_BODY_BYTES) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(
        self, scope: Message, receive: Callable[[], Awaitable[Message]], send: Callable[[Message], Awaitable[None]]
    ) -> None:
        if scope["type"] != "http" or scope["method"] in {"GET", "HEAD", "OPTIONS"}:
            await self.app(scope, receive, send)
            return
        length = dict(scope["headers"]).get(b"content-length", b"")
        too_large = length.isdigit() and int(length) > self.max_bytes
        body = bytearray()
        more = not too_large
        while more:
            message = await receive()
            if message["type"] != "http.request":  # the client went away
                return
            body += message.get("body", b"")
            more = message.get("more_body", False)
            if len(body) > self.max_bytes:
                too_large, more = True, False
        if too_large:
            response = JSONResponse(
                {"detail": f"the request body is larger than {self.max_bytes} bytes"},
                status_code=413,
                headers={"Connection": "close"},
            )
            await response(scope, receive, send)
            return
        replayed = False

        async def replay() -> Message:
            nonlocal replayed
            if replayed:
                return await receive()
            replayed = True
            return {"type": "http.request", "body": bytes(body), "more_body": False}

        await self.app(scope, replay, send)


class DocumentIn(BaseModel):
    content: str = Field(min_length=1, max_length=500_000, description="markdown, optionally with front matter")
    doc_id: str | None = Field(default=None, pattern=r"^[a-z0-9][a-z0-9._-]{0,99}$")
    source: str = Field(default="api", max_length=200, pattern=r"^[^\x00]*$")


class IndexIn(BaseModel):
    mode: Literal["full", "incremental"] = "incremental"


class QueryIn(BaseModel):
    question: str = Field(min_length=3, max_length=1000)
    mode: Literal["auto", "naive", "local", "global"] = "auto"


def create_app(
    runtime: Runtime | None = None, publisher: Any | None = None, registry: Registry | None = None
) -> FastAPI:
    rt = runtime or build_runtime()
    reg = registry or default_registry()
    limiter = RateLimiter(rt.cache, rt.settings.rate_limit_per_minute)
    events = publisher
    if events is None and rt.settings.kafka_bootstrap_servers:
        from .events.publisher import DocumentPublisher

        events = DocumentPublisher.from_settings(rt.settings)
    reg.gauge(
        "kg_graph_objects",
        "Objects in the graph store, by kind.",
        lambda: {k: float(v) for k, v in rt.store.stats().items()},
    )

    app = FastAPI(title="GraphRAG knowledge assistant", version="0.1.0")
    app.state.runtime = rt
    app.state.registry = reg
    app.state.publisher = events
    app.add_middleware(BodyLimit)

    def valid_key(api_key: str | None) -> bool:
        # bytes: compare_digest refuses text that is not ASCII. Headers arrive as Latin-1.
        given = (api_key or "").encode("latin-1", "replace")
        return bool(given) and any(hmac.compare_digest(given, k.encode()) for k in rt.settings.api_keys)

    def subject(request: Request, api_key: str | None) -> str:
        # only a valid key has a counter of its own; anything else counts for the address
        if valid_key(api_key):
            return f"key:{api_key}"
        return f"ip:{request.client.host if request.client else 'unknown'}"

    def rate_limited(request: Request, response: Response, x_api_key: str | None = Header(default=None)) -> None:
        decision = limiter.check(subject(request, x_api_key))
        if decision.limit:
            response.headers["X-RateLimit-Limit"] = str(decision.limit)
            response.headers["X-RateLimit-Remaining"] = str(decision.remaining)
        if not decision.allowed:
            reg.inc("kg_rate_limited_total")
            raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": str(decision.retry_after_s)})

    def require_key(x_api_key: str | None = Header(default=None)) -> None:
        if not rt.settings.api_keys:
            raise HTTPException(503, "writes are disabled: set KG_API_KEYS")
        if not valid_key(x_api_key):
            raise HTTPException(401, "missing or invalid X-API-Key")

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> JSONResponse:
        checks = {"store": rt.store.ping(), "cache": rt.cache.ping()}
        ready = checks["store"]  # the cache fails open, so it does not gate readiness
        revision = None
        if ready:
            try:
                revision = rt.store.graph_revision()
            except Exception:  # it went away since the ping, or is not migrated
                ready = checks["store"] = False
        body = {"ready": ready, "checks": checks, **rt.describe(), "graph_revision": revision}
        return JSONResponse(body, status_code=200 if ready else 503)

    @app.get("/metrics")
    def metrics() -> PlainTextResponse:
        usage = rt.meter.snapshot()
        reg.set("kg_llm_tokens_total", float(usage["prompt_tokens"]), {"kind": "prompt"})
        reg.set("kg_llm_tokens_total", float(usage["completion_tokens"]), {"kind": "completion"})
        return PlainTextResponse(reg.render(), media_type="text/plain; version=0.0.4")

    @app.get("/documents")
    def documents() -> list[dict[str, Any]]:
        return [
            {
                "doc_id": d.doc_id,
                "title": d.title,
                "type": d.doc_type,
                "content_hash": d.content_hash,
                "indexed": d.indexed_hash == d.content_hash,
            }
            for d in rt.store.list_documents()
        ]

    @app.post("/documents", dependencies=[Depends(require_key), Depends(rate_limited)])
    def post_document(
        body: DocumentIn, response: Response, x_request_id: str | None = Header(default=None)
    ) -> dict[str, Any]:
        try:
            # the id comes from the body or the front matter, never from the source label
            doc = make_document(body.content, source="", doc_id=body.doc_id)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        doc.source = body.source
        result = rt.store.upsert_document(doc)
        reg.inc("kg_documents_received_total", labels={"result": result})
        out: dict[str, Any] = {
            "doc_id": doc.doc_id,
            "title": doc.title,
            "content_hash": doc.content_hash,
            "result": result,
        }
        stored = rt.store.get_document(doc.doc_id)
        state = rt.store.index_state()
        # after a failed attempt the chunks may be stored but not yet in the graph
        behind = state.graph_stale or (events is None and state.communities_stale)
        if stored and stored.indexed_hash == stored.content_hash and not behind:
            response.status_code = 200
            return {**out, "status": "indexed"}
        if events is not None:
            try:
                ack = events.publish_ingested(doc, correlation_id=x_request_id)
            except Exception as exc:
                logger.warning("publish of %s failed: %s", doc.doc_id, exc)
                raise HTTPException(
                    503,
                    "the event bus is unavailable; the document is stored, retry later",
                    headers={"Retry-After": "5"},
                ) from exc
            response.status_code = 202
            return {**out, "status": "queued", "event": ack}
        run = rt.indexer.index([], only=doc.doc_id)
        reg.inc("kg_index_runs_total", labels={"mode": run.mode, "status": run.status})
        response.status_code = 201
        return {
            **out,
            "status": "indexed",
            "graph_revision": run.graph_revision,
            "chunks_extracted": run.chunks_extracted,
        }

    @app.post("/index", dependencies=[Depends(require_key)])
    def post_index(body: IndexIn) -> dict[str, Any]:
        run = rt.indexer.index([], full=body.mode == "full")
        reg.inc("kg_index_runs_total", labels={"mode": run.mode, "status": run.status})
        return {"run": asdict(run), "stats": rt.store.stats()}

    @app.post("/query", dependencies=[Depends(rate_limited)])
    def post_query(body: QueryIn, response: Response) -> dict[str, Any]:
        started = time.perf_counter()
        key = answer_key(rt.store.revision_key(), rt.engine.answered_with, body.mode, body.question)
        cached = rt.cache.get(key)
        if cached is not None:
            reg.inc("kg_answer_cache_total", labels={"result": "hit"})
            response.headers["X-Cache"] = "hit"
            data = json.loads(cached)
            reg.observe("kg_query_duration_seconds", time.perf_counter() - started, {"mode": data["mode"]})
            return data
        reg.inc("kg_answer_cache_total", labels={"result": "miss"})
        try:
            result = rt.engine.query(body.question, body.mode)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        data = result.to_dict()
        rt.cache.set(key, json.dumps(data), rt.settings.answer_cache_ttl_s)
        response.headers["X-Cache"] = "miss"
        reg.inc("kg_queries_total", labels={"mode": result.mode, "refused": str(result.refused).lower()})
        reg.observe("kg_query_duration_seconds", time.perf_counter() - started, {"mode": result.mode})
        return data

    @app.get("/entities")
    def search_entities(
        q: str = Query(default="", max_length=200),
        entity_type: str | None = Query(default=None, alias="type", max_length=50),
        limit: int = Query(default=50, ge=1, le=500),
    ) -> list[dict[str, Any]]:
        needle = q.strip().casefold()
        hits = []
        for ent in rt.store.entities():
            if entity_type and ent.type.casefold() != entity_type.casefold():
                continue
            names = [ent.name, *ent.aliases]
            if needle and not any(needle in n.casefold() for n in names):
                continue
            exact = bool(needle) and any(needle == n.casefold() for n in names)
            hits.append((not exact, -ent.degree, ent.name.casefold(), ent))
        hits.sort(key=lambda h: h[:3])
        return [
            {
                "id": ent.entity_id,
                "name": ent.name,
                "type": ent.type,
                "aliases": ent.aliases,
                "degree": ent.degree,
                "description": ent.description,
            }
            for *_, ent in hits[:limit]
        ]

    @app.get("/entities/{entity_id}")
    def get_entity(entity_id: str) -> dict[str, Any]:
        found = rt.store.get_entities([entity_id]) if "\x00" not in entity_id else {}
        if entity_id not in found:
            raise HTTPException(404, "unknown entity")
        ent = found[entity_id]
        relations = rt.store.relations_of(entity_id)
        others = rt.store.get_entities({r.source_id for r in relations} | {r.target_id for r in relations})
        neighbours = []
        for rel in relations:
            other_id = rel.target_id if rel.source_id == entity_id else rel.source_id
            other = others.get(other_id)
            neighbours.append(
                {
                    "relation_id": rel.relation_id,
                    "type": rel.type,
                    "direction": "out" if rel.source_id == entity_id else "in",
                    "entity": {
                        "id": other_id,
                        "name": other.name if other else None,
                        "type": other.type if other else None,
                    },
                    "weight": rel.weight,
                    "description": rel.description,
                    "chunk_ids": rel.chunk_ids,
                }
            )
        communities = [
            {"id": c.community_id, "level": c.level} for c in rt.store.communities() if entity_id in c.entity_ids
        ]
        return {
            "id": ent.entity_id,
            "name": ent.name,
            "type": ent.type,
            "description": ent.description,
            "aliases": ent.aliases,
            "degree": ent.degree,
            "neighbours": neighbours,
            "claims": [
                {"type": c.type, "description": c.description, "chunk_id": c.chunk_id}
                for c in rt.store.claims_for([entity_id])
            ],
            "communities": communities,
        }

    @app.get("/communities")
    def get_communities(level: int | None = Query(default=None, ge=0, le=100)) -> list[dict[str, Any]]:
        reports = {r.community_id: r for r in rt.store.reports(level)}
        out = []
        for c in rt.store.communities(level):
            report = reports.get(c.community_id)
            out.append(
                {
                    "id": c.community_id,
                    "level": c.level,
                    "parent_id": c.parent_id,
                    "size": len(c.entity_ids),
                    "title": report.title if report else None,
                    "rating": report.rating if report else None,
                    "summary": report.summary if report else None,
                    "findings": len(report.findings) if report else 0,
                }
            )
        return out

    @app.get("/communities/{community_id}")
    def get_community(community_id: str) -> dict[str, Any]:
        everything = rt.store.communities()
        community = next((c for c in everything if c.community_id == community_id), None)
        if community is None:
            raise HTTPException(404, "unknown community")
        report = next((r for r in rt.store.reports(community.level) if r.community_id == community_id), None)
        members = rt.store.get_entities(community.entity_ids)
        return {
            "id": community.community_id,
            "level": community.level,
            "parent_id": community.parent_id,
            "size": len(community.entity_ids),
            "children": [
                {"id": c.community_id, "level": c.level, "size": len(c.entity_ids)}
                for c in everything
                if c.parent_id == community_id
            ],
            "members": sorted(
                ({"id": e.entity_id, "name": e.name, "type": e.type, "degree": e.degree} for e in members.values()),
                key=lambda m: (-m["degree"], m["name"].casefold()),
            ),
            "report": (
                {
                    "title": report.title,
                    "summary": report.summary,
                    "rating": report.rating,
                    "generator": report.generator,
                    "findings": [asdict(f) for f in report.findings],
                }
                if report
                else None
            ),
        }

    @app.get("/evaluation")
    def get_evaluation() -> JSONResponse:
        path = rt.settings.eval_report_path
        if path is None or not path.is_file():
            raise HTTPException(404, "no evaluation report: run `python -m graphrag_kb eval --out <KG_EVAL_REPORT>`")
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise HTTPException(500, "the evaluation report could not be read") from exc
        return JSONResponse(data)

    @app.exception_handler(RequestValidationError)
    async def invalid(_request: Request, exc: RequestValidationError) -> JSONResponse:
        # without "input" and "ctx": they repeat what was sent, whatever its size
        errors = [{k: e[k] for k in ("type", "loc", "msg")} for e in exc.errors()]
        return JSONResponse({"detail": errors}, status_code=422)

    @app.exception_handler(psycopg.Error)
    async def store_error(request: Request, exc: psycopg.Error) -> JSONResponse:
        if not is_store_outage(exc):
            return await unhandled(request, exc)
        logger.warning("the store is unavailable on %s: %s", request.url.path, exc)
        return JSONResponse(
            {"detail": "the graph store is unavailable, retry later"}, status_code=503, headers={"Retry-After": "5"}
        )

    @app.exception_handler(LLMError)
    async def model_error(request: Request, exc: LLMError) -> JSONResponse:
        logger.error("model call failed on %s: %s", request.url.path, exc)
        return JSONResponse({"detail": "the model provider gave no usable reply"}, status_code=502)

    @app.exception_handler(Exception)
    async def unhandled(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("unhandled error on %s", request.url.path)
        return JSONResponse({"detail": "internal error"}, status_code=500)

    return app


def get_app() -> FastAPI:
    """Factory for uvicorn: ``uvicorn graphrag_kb.api:get_app --factory``."""
    return create_app()
