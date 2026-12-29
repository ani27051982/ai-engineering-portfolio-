# Hybrid retrieval in process: BM25 and dense rankings over the chunks of the document versions
# in force on the requested date, fused with Reciprocal Rank Fusion.
#
# Author: Animesh Kumar Dubey

"""In-process retrieval and RRF.

``InMemoryIndex`` keeps every chunk of every version, with its terms and its vector. A request
names an ``as_of`` date; the index builds (and caches) a view over the versions in force that
day, so superseded versions are indexed but filtered out unless a historical date is asked for.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date

import numpy as np

from .bm25 import BM25Index
from .corpus import Chunk, Document, in_force
from .embeddings import Embedder, embed_query
from .text import tokenize

MODES = ("hybrid", "bm25", "dense")


class StaleIndexError(RuntimeError):
    """The database ranked a chunk this process has not loaded yet: another replica changed the
    corpus a moment ago."""


@dataclass(frozen=True)
class RankScore:
    rank: int
    score: float

    def as_dict(self) -> dict:
        return {"rank": self.rank, "score": round(self.score, 6)}


@dataclass
class Hit:
    chunk: Chunk
    score: float
    rank: int
    lexical: RankScore | None = None
    dense: RankScore | None = None
    support: float | None = None

    def as_dict(self) -> dict:
        c = self.chunk
        return {
            "rank": self.rank,
            "chunk_id": c.chunk_id,
            "doc_id": c.doc_id,
            "version": c.version,
            "section": c.section,
            "heading": c.heading,
            "title": c.title,
            "score": round(self.score, 6),
            "lexical": self.lexical.as_dict() if self.lexical else None,
            "dense": self.dense.as_dict() if self.dense else None,
            "text": c.text,
        }


def rrf_fuse(rankings: dict[str, list[tuple[str, float]]], k: int = 60) -> list[tuple[str, float, dict]]:
    """``sum(1 / (k + rank))`` over every ranking a chunk appears in. Ranks are compared, never
    raw scores, because BM25 and cosine live on different scales."""
    fused: dict[str, float] = {}
    detail: dict[str, dict[str, RankScore]] = {}
    for name, ranking in rankings.items():
        for rank, (cid, score) in enumerate(ranking, start=1):
            fused[cid] = fused.get(cid, 0.0) + 1.0 / (k + rank)
            detail.setdefault(cid, {})[name] = RankScore(rank, score)
    order = sorted(fused, key=lambda cid: (-fused[cid], cid))
    return [(cid, fused[cid], detail[cid]) for cid in order]


@dataclass
class View:
    """The in-force chunk set for one date."""

    ids: list[str]
    bm25: BM25Index
    matrix: np.ndarray
    terms: dict[str, set[str]] = field(default_factory=dict)


class InMemoryIndex:
    backend = "memory"

    def __init__(self, docs: Iterable[Document], embedder: Embedder, *, k1: float = 1.2, b: float = 0.75,
                 rrf_k: int = 60, candidates: int = 50, vectors: dict[str, np.ndarray] | None = None) -> None:
        self.docs = list(docs)
        self.embedder = embedder
        self.k1, self.b, self.rrf_k, self.candidates = k1, b, rrf_k, candidates
        self.chunks: dict[str, Chunk] = {c.chunk_id: c for d in self.docs for c in d.chunks}
        self.chunk_terms: dict[str, list[str]] = {cid: tokenize(c.index_text) for cid, c in self.chunks.items()}
        ids = list(self.chunks)
        if vectors is not None and all(cid in vectors for cid in ids):
            mat = np.vstack([vectors[cid] for cid in ids]) if ids else np.zeros((0, embedder.dim))
        else:
            mat = embedder.embed([self.chunks[cid].index_text for cid in ids])
        self.vectors: dict[str, np.ndarray] = {cid: mat[i] for i, cid in enumerate(ids)}
        self._views: dict[frozenset[str], View] = {}
        self._lock = threading.Lock()

    def view(self, as_of: date) -> View:
        keys = frozenset(in_force(self.docs, as_of))
        with self._lock:
            v = self._views.get(keys)
            if v is None:
                ids = sorted(cid for cid, c in self.chunks.items() if f"{c.doc_id}:{c.version}" in keys)
                bm25 = BM25Index(ids, [self.chunk_terms[i] for i in ids], self.k1, self.b)
                mat = (np.vstack([self.vectors[i] for i in ids]) if ids
                       else np.zeros((0, self.embedder.dim), dtype=np.float32))
                v = View(ids, bm25, mat, {i: set(self.chunk_terms[i]) for i in ids})
                self._views[keys] = v
            return v

    def lexical_ranking(self, query: str, as_of: date, limit: int) -> list[tuple[str, float]]:
        return self.view(as_of).bm25.search(tokenize(query), limit)

    def dense_ranking(self, qvec: np.ndarray, as_of: date, limit: int) -> list[tuple[str, float]]:
        v = self.view(as_of)
        if not v.ids:
            return []
        sims = v.matrix @ qvec.astype(np.float32)
        order = sorted(range(len(v.ids)), key=lambda i: (-float(sims[i]), v.ids[i]))[:limit]
        return [(v.ids[i], float(sims[i])) for i in order if sims[i] > 0]

    def search(self, query: str, mode: str, k: int, as_of: date, qvec: np.ndarray | None = None) -> list[Hit]:
        if mode not in MODES:
            raise ValueError(f"unknown mode {mode!r}")
        limit = max(self.candidates, k)
        if qvec is None and mode != "bm25":
            qvec = embed_query(self.embedder, query)
        if mode == "bm25":
            ranking = self.lexical_ranking(query, as_of, limit)
            return [Hit(self.chunks[cid], s, r, lexical=RankScore(r, s))
                    for r, (cid, s) in enumerate(ranking[:k], start=1)]
        if mode == "dense":
            ranking = self.dense_ranking(qvec, as_of, limit)
            return [Hit(self.chunks[cid], s, r, dense=RankScore(r, s))
                    for r, (cid, s) in enumerate(ranking[:k], start=1)]
        fused = rrf_fuse({"lexical": self.lexical_ranking(query, as_of, limit),
                          "dense": self.dense_ranking(qvec, as_of, limit)}, self.rrf_k)
        return [Hit(self.chunks[cid], s, r, lexical=d.get("lexical"), dense=d.get("dense"))
                for r, (cid, s, d) in enumerate(fused[:k], start=1)]

    def support(self, query: str, chunk_id: str, as_of: date) -> float:
        v = self.view(as_of)
        return v.bm25.support(tokenize(query), v.terms.get(chunk_id) or set(tokenize(self.chunks[chunk_id].index_text)))
