# Storage interface and the in-memory store used offline: documents and chunk vectors, the
# audit trail of every question, the transactional outbox and the per-document statistics.
#
# Author: Animesh Kumar Dubey

"""Stores. ``open_store`` returns ``PgStore`` when DATABASE_URL is set, else ``MemoryStore``.

Both have the same methods. The audit record and its outbox event are written together (one
lock here, one transaction in Postgres), so an event exists if and only if the audit row does.
"""

from __future__ import annotations

import copy
import threading
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

import numpy as np

from .corpus import Document


@dataclass
class OutboxEvent:
    id: int
    topic: str
    key: str
    payload: dict[str, Any]
    headers: dict[str, str]
    created_at: datetime


Event = tuple[str, str, dict[str, Any], dict[str, str]]  # topic, key, payload, headers


class EmbedderMismatchError(ValueError):
    """The stored vectors were made by another embedder; mixing two would break the ranking."""

    def __init__(self, stored: str, mine: str) -> None:
        super().__init__(f"the stored vectors were made by {stored}, not by {mine}; "
                         "restart this process so that it loads or re-embeds the corpus")


class Store(Protocol):
    kind: str

    # Swaps the whole corpus (re-embedding), only if its revision is still ``expected``: False,
    # and nothing written, when another writer was faster.
    def replace_corpus(self, docs: list[Document], vectors: dict[str, np.ndarray], embedder: str,
                       events: dict[str, Event], expected: str) -> bool: ...
    # Adds or replaces these versions in one transaction and leaves every other version alone.
    # ``events`` maps a document key to its event. Returns the keys that were new or changed.
    def upsert_documents(self, docs: list[Document], vectors: dict[str, np.ndarray], embedder: str,
                         events: dict[str, Event]) -> list[str]: ...
    def load_documents(self) -> tuple[list[Document], dict[str, np.ndarray], str | None]: ...
    def corpus_revision(self) -> str: ...
    def record_answer(self, audit: dict[str, Any], event: tuple[str, str, dict, dict] | None) -> None: ...
    def get_audit(self, request_id: str) -> dict[str, Any] | None: ...
    def recent_audit(self, limit: int = 50) -> list[dict[str, Any]]: ...
    def fetch_outbox(self, limit: int) -> list[OutboxEvent]: ...
    def mark_published(self, ids: list[int]) -> None: ...
    def outbox_pending(self) -> int: ...
    def apply_answer_event(self, event_id: str, payload: dict[str, Any]) -> bool: ...
    def doc_stats(self) -> list[dict[str, Any]]: ...
    def ping(self) -> bool: ...
    def close(self) -> None: ...


def doc_stat_deltas(payload: dict[str, Any]) -> tuple[dict[str, dict[str, int]], str | None]:
    """What one answers.v1 event adds to the per-document statistics: every cited document gets
    +1 answers_citing; the document of the top retrieved chunk gets +1 retrieved_top1 and, when
    the request was refused, +1 refusals_top1."""
    deltas: dict[str, dict[str, int]] = {}
    for doc in sorted(set(payload.get("cited_doc_ids") or [])):
        deltas.setdefault(doc, {"answers_citing": 0, "retrieved_top1": 0, "refusals_top1": 0})
        deltas[doc]["answers_citing"] += 1
    top = payload.get("top_doc_id")
    if top:
        d = deltas.setdefault(top, {"answers_citing": 0, "retrieved_top1": 0, "refusals_top1": 0})
        d["retrieved_top1"] += 1
        if payload.get("refused"):
            d["refusals_top1"] += 1
    return deltas, payload.get("refusal_reason") if payload.get("refused") else None


class MemoryStore:
    """Everything in process memory: the offline default. Lost on restart."""

    kind = "memory"

    def __init__(self, keep_outbox: bool = False, max_audit: int = 10000) -> None:
        self._lock = threading.RLock()
        self._docs: dict[str, Document] = {}
        self._vectors: dict[str, np.ndarray] = {}
        self._embedder: str | None = None
        self._audit: dict[str, dict[str, Any]] = {}
        self._audit_order: list[str] = []
        self._max_audit = max_audit
        self._outbox: list[OutboxEvent] = []
        self._next_id = 1
        # without Kafka nothing would drain the outbox, so it is only kept when a relay runs
        self.keep_outbox = keep_outbox
        self._processed: set[str] = set()
        self._stats: dict[str, dict[str, int]] = {}
        self._refusals: dict[str, int] = {}
        self._revision = 0

    def _enqueue(self, events) -> None:
        if not self.keep_outbox:
            return
        for topic, key, payload, headers in events:
            self._outbox.append(OutboxEvent(self._next_id, topic, key, payload, headers, datetime.now(UTC)))
            self._next_id += 1

    def replace_corpus(self, docs, vectors, embedder, events, expected) -> bool:
        with self._lock:
            if str(self._revision) != expected:
                return False
            self._docs = {d.key: d for d in docs}
            self._vectors = dict(vectors)
            self._embedder = embedder
            self._revision += 1
            self._enqueue(events.values())
            return True

    def upsert_documents(self, docs, vectors, embedder, events) -> list[str]:
        with self._lock:
            changed = [d for d in docs if d.key not in self._docs or self._docs[d.key].sha256 != d.sha256]
            if changed and self._docs and self._embedder != embedder:
                raise EmbedderMismatchError(self._embedder or "none", embedder)
            for doc in changed:
                old = self._docs.get(doc.key)
                for c in old.chunks if old else ():
                    self._vectors.pop(c.chunk_id, None)
                self._docs[doc.key] = doc
                self._vectors.update({c.chunk_id: vectors[c.chunk_id] for c in doc.chunks})
            if changed:
                self._embedder = embedder
                self._revision += 1
                self._enqueue([events[d.key] for d in changed if d.key in events])
            return [d.key for d in changed]

    def load_documents(self):
        with self._lock:
            return list(self._docs.values()), dict(self._vectors), self._embedder

    def corpus_revision(self) -> str:
        with self._lock:
            return str(self._revision)

    def record_answer(self, audit, event) -> None:
        with self._lock:
            rid = audit["request_id"]
            if rid in self._audit:
                return  # as in Postgres: an audit record is written once and never changed
            self._audit_order.append(rid)
            self._audit[rid] = copy.deepcopy(audit)
            while len(self._audit_order) > self._max_audit:
                self._audit.pop(self._audit_order.pop(0), None)
            if event is not None:
                self._enqueue([event])

    def get_audit(self, request_id):
        with self._lock:
            a = self._audit.get(request_id)
            return copy.deepcopy(a) if a else None

    def recent_audit(self, limit=50):
        with self._lock:
            return [copy.deepcopy(self._audit[r]) for r in reversed(self._audit_order[-limit:])]

    def fetch_outbox(self, limit):
        with self._lock:
            return list(self._outbox[:limit])

    def mark_published(self, ids) -> None:
        with self._lock:
            done = set(ids)
            self._outbox = [e for e in self._outbox if e.id not in done]

    def outbox_pending(self) -> int:
        with self._lock:
            return len(self._outbox)

    def apply_answer_event(self, event_id, payload) -> bool:
        with self._lock:
            if event_id in self._processed:
                return False
            deltas, reason = doc_stat_deltas(payload)
            for doc, d in deltas.items():
                row = self._stats.setdefault(doc, {"answers_citing": 0, "retrieved_top1": 0, "refusals_top1": 0})
                for k, v in d.items():
                    row[k] += v
            if reason:
                self._refusals[reason] = self._refusals.get(reason, 0) + 1
            self._processed.add(event_id)
            return True

    def doc_stats(self):
        with self._lock:
            return [{"doc_id": d, **v} for d, v in sorted(self._stats.items())]

    def refusal_stats(self) -> dict[str, int]:
        with self._lock:
            return dict(sorted(self._refusals.items()))

    def ping(self) -> bool:
        return True

    def close(self) -> None:
        pass


def new_request_id() -> str:
    return uuid.uuid4().hex


def open_store(settings, *, keep_outbox: bool = False) -> Store:
    if settings.database_url:
        from .pgstore import PgStore

        return PgStore(settings)
    return MemoryStore(keep_outbox=keep_outbox)
