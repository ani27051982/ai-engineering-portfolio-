# Author: Animesh Kumar Dubey

"""Runbook search and episodic memory behind one small interface, in memory or in Postgres."""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

from ..config import Settings
from .corpus import history_doc, load_history, load_runbooks
from .retrieval import Doc, Embedder, HashingEmbedder, HybridIndex, OpenAIEmbedder


def make_embedder(settings: Settings) -> Embedder:
    if settings.embeddings_provider == "openai":
        if not settings.openai_api_key:
            raise ValueError("EMBEDDINGS_PROVIDER=openai needs OPENAI_API_KEY")
        return OpenAIEmbedder(
            settings.openai_api_key,
            settings.openai_embed_model,
            settings.embedding_dim,
            settings.openai_base_url,
            timeout=settings.http_timeout_s,
        )
    return HashingEmbedder(settings.embedding_dim)


def runbook_hit(doc: Doc, score: float, ranks: dict[str, int]) -> dict[str, Any]:
    return {
        "chunk_id": doc.id,
        "runbook_id": doc.meta.get("runbook_id"),
        "title": doc.title,
        "section": doc.meta.get("section"),
        "fault_type": doc.meta.get("fault_type"),
        "text": doc.text,
        "score": round(score, 6),
        "ranks": ranks,
    }


def incident_hit(doc: Doc, score: float, ranks: dict[str, int]) -> dict[str, Any]:
    return {
        "incident_id": doc.id,
        "title": doc.title,
        "service": doc.meta.get("service"),
        "fault_type": doc.meta.get("fault_type"),
        "root_cause": doc.meta.get("root_cause"),
        "resolution": doc.meta.get("resolution"),
        "score": round(score, 6),
        "ranks": ranks,
    }


class MemoryKnowledge:
    """Both indexes in process (numpy and BM25)."""

    backend = "memory"

    def __init__(self, runbooks: list[Doc], history: list[Doc], embedder: Embedder) -> None:
        self.embedder = embedder
        self.runbooks = HybridIndex(runbooks, embedder)
        self.memory = HybridIndex(history, embedder)

    @classmethod
    def from_files(
        cls, runbooks_dir: Path, history_file: Path, embedder: Embedder | None = None
    ) -> MemoryKnowledge:
        return cls(
            load_runbooks(runbooks_dir), load_history(history_file), embedder or HashingEmbedder()
        )

    def copy(self) -> MemoryKnowledge:
        """The same documents; what one copy remembers the other does not see."""
        other = copy.copy(self)
        other.memory = self.memory.copy()
        return other

    def search_runbooks(self, query: str, k: int = 3) -> list[dict[str, Any]]:
        return [runbook_hit(h.doc, h.score, h.ranks) for h in self.runbooks.search(query, k)]

    def find_similar_incidents(self, query: str, k: int = 3) -> list[dict[str, Any]]:
        return [incident_hit(h.doc, h.score, h.ranks) for h in self.memory.search(query, k)]

    def remember(self, item: dict[str, Any]) -> None:
        self.memory.add(history_doc(item))

    def counts(self) -> dict[str, int]:
        return {"runbook_chunks": len(self.runbooks.docs), "incident_memory": len(self.memory.docs)}
