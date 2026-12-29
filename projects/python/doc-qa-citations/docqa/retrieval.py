# Author: Animesh Kumar Dubey

"""BM25, vector and hybrid (Reciprocal Rank Fusion) retrieval over the stored chunks."""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

import numpy as np

from .bm25 import BM25
from .config import Settings
from .embeddings import Embedder
from .store import ChunkRow, CorpusChanged, EmbedderMismatch, Store
from .text import tokenize

Mode = Literal["bm25", "vector", "hybrid", "pg", "pg-fts", "pg-vector"]
# In process: BM25 and numpy over chunks loaded from the store (SQLite or Postgres).
IN_PROCESS_MODES: tuple[str, ...] = ("bm25", "vector", "hybrid")
# In Postgres: full-text search (ts_rank_cd) and pgvector (HNSW, cosine), fused by the
# same RRF in Python as "hybrid". Only with a PgStore (DATABASE_URL).
PG_MODES: tuple[str, ...] = ("pg", "pg-fts", "pg-vector")
MODES: tuple[str, ...] = IN_PROCESS_MODES + PG_MODES


@dataclass(frozen=True)
class RankScore:
    rank: int  # 1 based
    score: float


@dataclass(frozen=True)
class Hit:
    chunk: ChunkRow
    # BM25 score, ts_rank_cd, cosine similarity or fused RRF score, depending on mode
    score: float
    bm25: RankScore | None = None
    vector: RankScore | None = None
    fts: RankScore | None = None  # Postgres full-text rank (pg modes only)

    def to_dict(self) -> dict:
        def rs(value: RankScore | None) -> dict | None:
            return None if value is None else {"rank": value.rank, "score": round(value.score, 4)}

        body = {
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
        if self.fts is not None:
            body["fts"] = rs(self.fts)
        return body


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
    embedder: str | None  # that built the matrix
    has_words: np.ndarray | None  # False for a passage without a single word: a zero vector


class Retriever:
    def __init__(self, store: Store, embedder: Embedder, settings: Settings,
                 query_embedder: Embedder | None = None) -> None:
        self.store = store
        self.embedder = embedder
        # Embeds questions; with Redis this is a CachedEmbedder around ``embedder``.
        self.query_embedder = query_embedder or embedder
        self.settings = settings
        self._index: _Index | None = None
        self._lock = threading.Lock()

    @property
    def has_pg(self) -> bool:
        return getattr(self.store, "kind", None) == "postgres"

    def modes(self) -> tuple[str, ...]:
        return MODES if self.has_pg else IN_PROCESS_MODES

    def idf_for(self, question: str, mode: str) -> Callable[[str], float]:
        """The support gate's idf. In pg modes it is counted in SQL for the question's
        terms only (the gate and the extractive answerer only ask about those), so an
        answer never loads the corpus into memory; the numbers equal the BM25 index's."""
        if mode not in PG_MODES:
            return self.idf
        table = self.store.term_idf(tokenize(question))  # type: ignore[attr-defined]
        fallback = max(table.values(), default=0.0)
        return lambda term: table.get(term, fallback)

    def ensure_embeddings(self) -> int:
        """Re-embed every chunk if the store was built with a different embedder, or if an
        older release left vectors of two embedders in it."""
        for last in (False, False, True):
            stored = self.store.embedder_name()
            if stored is None or (stored == self.embedder.name
                                  and not self.store.mixed_vectors()):
                return 0
            chunks = self.store.chunk_texts()
            if not chunks:
                return 0
            vectors = self.embedder.embed([text for _, text in chunks])
            try:
                self.store.replace_embeddings([i for i, _ in chunks], vectors, self.embedder.name)
                return len(chunks)
            except CorpusChanged:
                if last:
                    raise
        raise AssertionError("unreachable")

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
                self._index = _Index(revision, chunks, bm25, matrix, self.store.embedder_name(),
                                     None if matrix is None else matrix.any(axis=1))
            return self._index

    def idf(self, term: str) -> float:
        return self.index().bm25.idf(term)

    def _bm25_ranking(self, idx: _Index, query: str, n: int) -> list[tuple[int, float]]:
        return idx.bm25.top(tokenize(query), n)

    def _vector_ranking(self, idx: _Index, query: str, n: int) -> list[tuple[int, float]]:
        if idx.matrix is None:
            return []
        self._check_embedder(idx.embedder)
        q = self.query_embedder.embed([query])[0]
        if not q.any():  # not a single word: nothing is near it
            return []
        sims = idx.matrix @ q
        order = np.argsort(-sims, kind="stable")
        order = order[idx.has_words[order]][:n]
        return [(int(i), float(sims[i])) for i in order]

    def _check_embedder(self, stored: str | None) -> None:
        """Another process may re-embed the corpus while this one runs."""
        if stored is not None and stored != self.embedder.name:
            raise EmbedderMismatch(stored, self.embedder.name)

    def _pg_search(self, query: str, mode: str, k: int) -> list[Hit]:
        if not self.has_pg:
            raise ValueError(f"mode {mode} needs PostgreSQL: set DATABASE_URL")
        if not query.strip():
            return []
        depth = max(k, self.settings.candidates)
        fts = self.store.search_fts(query, depth) if mode in ("pg", "pg-fts") else []  # type: ignore[attr-defined]
        vector = []
        if mode in ("pg", "pg-vector"):
            self._check_embedder(self.store.embedder_name())
            q = self.query_embedder.embed([query])[0]
            vector = self.store.search_vector(q, depth) if q.any() else []  # type: ignore[attr-defined]
        rows = {c.id: c for c, _ in fts} | {c.id: c for c, _ in vector}
        fts_info = {c.id: RankScore(r, s) for r, (c, s) in enumerate(fts, start=1)}
        vector_info = {c.id: RankScore(r, s) for r, (c, s) in enumerate(vector, start=1)}
        if mode == "pg-fts":
            ranked = [(c.id, s) for c, s in fts]
        elif mode == "pg-vector":
            ranked = [(c.id, s) for c, s in vector]
        else:
            ranked = rrf_fuse(
                {"fts": [c.id for c, _ in fts], "vector": [c.id for c, _ in vector]},
                {"fts": self.settings.bm25_weight, "vector": self.settings.vector_weight},
                k=self.settings.rrf_k,
            )
        return [Hit(rows[i], score, None, vector_info.get(i), fts_info.get(i))
                for i, score in ranked[:k]]

    def search(self, query: str, mode: str = "hybrid", k: int = 5) -> list[Hit]:
        if mode not in MODES:
            raise ValueError(f"mode must be one of {', '.join(MODES)}")
        if mode in PG_MODES:
            return self._pg_search(query, mode, k)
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
