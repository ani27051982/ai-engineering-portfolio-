"""BM25, vector and hybrid (Reciprocal Rank Fusion) retrieval over the stored chunks."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Literal

import numpy as np

from .bm25 import BM25
from .config import Settings
from .embeddings import Embedder
from .store import ChunkRow, Store
from .text import tokenize

Mode = Literal["bm25", "vector", "hybrid"]
MODES: tuple[str, ...] = ("bm25", "vector", "hybrid")


@dataclass(frozen=True)
class RankScore:
    rank: int  # 1 based
    score: float


@dataclass(frozen=True)
class Hit:
    chunk: ChunkRow
    score: float  # BM25 score, cosine similarity or fused RRF score, depending on mode
    bm25: RankScore | None = None
    vector: RankScore | None = None

    def to_dict(self) -> dict:
        def rs(value: RankScore | None) -> dict | None:
            return None if value is None else {"rank": value.rank, "score": round(value.score, 4)}

        return {
            "chunk_id": self.chunk.id,
            "doc_id": self.chunk.doc_id,
            "title": self.chunk.title,
            "page": self.chunk.page,
            "start": self.chunk.start,
            "end": self.chunk.end,
            "score": round(self.score, 6),
            "bm25": rs(self.bm25),
            "vector": rs(self.vector),
            "text": self.chunk.text,
        }


def rrf_fuse(
    rankings: dict[str, list[int]], weights: dict[str, float], k: int = 60
) -> list[tuple[int, float]]:
    """Weighted Reciprocal Rank Fusion: score(d) = sum_r w_r / (k + rank_r(d)).

    ``rankings`` maps a retriever name to item ids, best first. Ties keep the order of
    the first retriever that ranked the item higher.
    """
    fused: dict[int, float] = {}
    best_rank: dict[int, int] = {}
    for name, ids in rankings.items():
        weight = weights.get(name, 1.0)
        for rank, item in enumerate(ids, start=1):
            fused[item] = fused.get(item, 0.0) + weight / (k + rank)
            best_rank[item] = min(best_rank.get(item, rank), rank)
    return sorted(fused.items(), key=lambda kv: (-kv[1], best_rank[kv[0]], kv[0]))


@dataclass
class _Index:
    revision: int
    chunks: list[ChunkRow]
    bm25: BM25
    matrix: np.ndarray | None


class Retriever:
    def __init__(self, store: Store, embedder: Embedder, settings: Settings) -> None:
        self.store = store
        self.embedder = embedder
        self.settings = settings
        self._index: _Index | None = None
        self._lock = threading.Lock()

    def ensure_embeddings(self) -> int:
        """Re-embed every chunk if the store was built with a different embedder."""
        stored = self.store.embedder_name()
        if stored is None or stored == self.embedder.name:
            return 0
        chunks, _ = self.store.load_chunks()
        if chunks:
            vectors = self.embedder.embed([c.text for c in chunks])
            self.store.replace_embeddings([c.id for c in chunks], vectors, self.embedder.name)
        return len(chunks)

    def index(self) -> _Index:
        revision = self.store.revision()
        with self._lock:
            if self._index is None or self._index.revision != revision:
                chunks, matrix = self.store.load_chunks()
                bm25 = BM25(
                    [tokenize(f"{c.title} {c.text}") for c in chunks],
                    k1=self.settings.bm25_k1,
                    b=self.settings.bm25_b,
                )
                self._index = _Index(revision, chunks, bm25, matrix)
            return self._index

    def idf(self, term: str) -> float:
        return self.index().bm25.idf(term)

    def _bm25_ranking(self, idx: _Index, query: str, n: int) -> list[tuple[int, float]]:
        return idx.bm25.top(tokenize(query), n)

    def _vector_ranking(self, idx: _Index, query: str, n: int) -> list[tuple[int, float]]:
        if idx.matrix is None:
            return []
        q = self.embedder.embed([query])[0]
        sims = idx.matrix @ q
        order = np.argsort(-sims, kind="stable")[:n]
        return [(int(i), float(sims[i])) for i in order]

    def search(self, query: str, mode: str = "hybrid", k: int = 5) -> list[Hit]:
        if mode not in MODES:
            raise ValueError(f"mode must be one of {', '.join(MODES)}")
        idx = self.index()
        if not idx.chunks or not query.strip():
            return []
        depth = max(k, self.settings.candidates)
        bm25 = self._bm25_ranking(idx, query, depth) if mode in ("bm25", "hybrid") else []
        vector = self._vector_ranking(idx, query, depth) if mode in ("vector", "hybrid") else []
        bm25_info = {i: RankScore(r, s) for r, (i, s) in enumerate(bm25, start=1)}
        vector_info = {i: RankScore(r, s) for r, (i, s) in enumerate(vector, start=1)}

        if mode == "bm25":
            ranked = bm25
        elif mode == "vector":
            ranked = vector
        else:
            ranked = rrf_fuse(
                {"bm25": [i for i, _ in bm25], "vector": [i for i, _ in vector]},
                {"bm25": self.settings.bm25_weight, "vector": self.settings.vector_weight},
                k=self.settings.rrf_k,
            )
        return [
            Hit(idx.chunks[i], score, bm25_info.get(i), vector_info.get(i))
            for i, score in ranked[:k]
        ]
