# Author: Animesh Kumar Dubey

"""Storage interfaces: the schema index (RAG documents and their vectors) and the
application store (query log, feedback, example candidates, evaluation runs).

Both have an in-memory implementation (offline tests, the smoke run, the default when no
DATABASE_URL is set) and a PostgreSQL one (pgvector for the index)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol

from ..retrieval import Hit, SchemaDoc


class SchemaIndex(Protocol):
    backend: str
    embedder: str

    def replace(self, docs: list[SchemaDoc], vectors: list[list[float]], embedder: str) -> None: ...
    def add(self, docs: list[SchemaDoc], vectors: list[list[float]]) -> None: ...
    def docs(self) -> list[SchemaDoc]: ...
    def counts(self) -> dict[str, int]: ...
    def search(self, question: str, query_vector: list[float], k: int = 24) -> list[Hit]: ...


@dataclass
class QueryLogEntry:
    event_id: str
    query_id: str
    user_id: str
    tenant: str | None
    question: str
    status: str
    sql: str | None
    executed_sql: str | None
    tables: list[str]
    row_count: int
    repairs: int
    generator: str
    cache_hit: bool
    latency_ms: float
    error: str | None
    occurred_at: str

    @classmethod
    def from_event(cls, event: dict[str, Any]) -> QueryLogEntry:
        return cls(
            event_id=event["event_id"],
            query_id=event["query_id"],
            user_id=event["user_id"],
            tenant=event.get("tenant"),
            question=event["question"],
            status=event["status"],
            sql=event.get("sql"),
            executed_sql=event.get("executed_sql"),
            tables=list(event.get("tables", [])),
            row_count=int(event.get("row_count", 0)),
            repairs=int(event.get("repairs", 0)),
            generator=event["generator"],
            cache_hit=bool(event.get("cache_hit", False)),
            latency_ms=float(event["latency_ms"]),
            error=event.get("error"),
            occurred_at=event["occurred_at"],
        )

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class Candidate:
    candidate_id: int
    feedback_event_id: str
    question: str
    sql: str
    source: str  # thumbs_up | correction
    status: str = "pending"  # pending | approved | rejected
    validation: str = ""
    reviewed_by: str | None = None
    reviewed_at: str | None = None
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class FeedbackResult:
    written: bool  # False when the event was already recorded (a replay)
    candidate: Candidate | None = None


@dataclass
class EvalRun:
    run_id: int
    generator: str
    summary: dict[str, Any]
    report: dict[str, Any] = field(repr=False, default_factory=dict)
    created_at: str = ""


class AppStore(Protocol):
    backend: str

    def record_query(self, entry: QueryLogEntry) -> bool: ...
    def history(
        self, user_id: str | None = None, limit: int = 50, tenant: str | None = None
    ) -> list[QueryLogEntry]: ...
    def record_feedback(self, event: dict[str, Any], validation: str, valid: bool) -> FeedbackResult: ...
    def candidates(self, status: str | None = "pending", limit: int = 100) -> list[Candidate]: ...
    def review(self, candidate_id: int, approve: bool, reviewer: str) -> Candidate: ...
    def save_eval_run(self, generator: str, summary: dict[str, Any], report: dict[str, Any]) -> int: ...
    def latest_eval_run(self) -> EvalRun | None: ...
    def ping(self) -> bool: ...
    def close(self) -> None: ...
