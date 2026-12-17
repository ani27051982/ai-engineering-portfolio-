# Author: Animesh Kumar Dubey

"""Hybrid retrieval over schema documents: Okapi BM25 and cosine similarity over
embeddings, fused with reciprocal rank fusion (RRF, k = 60).

``MemorySchemaIndex`` keeps everything in process (numpy). The PostgreSQL index
(store/postgres.py) runs the same two searches in SQL (ts_rank_cd over a generated
tsvector, and pgvector's HNSW cosine search) and fuses them with the same function.
"""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass

import numpy as np

from ..embeddings import cosine_matrix
from ..text import tokenize
from .documents import SchemaDoc

RRF_K = 60


@dataclass(frozen=True)
class Hit:
    doc: SchemaDoc
    score: float
    keyword_rank: int | None
    vector_rank: int | None


def rrf_fuse(
    keyword: list[str], vector: list[str], docs: dict[str, SchemaDoc], k: int, rrf_k: int = RRF_K
) -> list[Hit]:
    scores: dict[str, float] = {}
    k_rank = {doc_id: i + 1 for i, doc_id in enumerate(keyword)}
    v_rank = {doc_id: i + 1 for i, doc_id in enumerate(vector)}
    for doc_id in set(k_rank) | set(v_rank):
        score = 0.0
        if doc_id in k_rank:
            score += 1.0 / (rrf_k + k_rank[doc_id])
        if doc_id in v_rank:
            score += 1.0 / (rrf_k + v_rank[doc_id])
        scores[doc_id] = score
    ordered = sorted(scores, key=lambda d: (-scores[d], d))[:k]
    return [Hit(docs[d], scores[d], k_rank.get(d), v_rank.get(d)) for d in ordered if d in docs]


class BM25:
    def __init__(self, texts: list[str], k1: float = 1.2, b: float = 0.75) -> None:
        self.k1, self.b = k1, b
        self.docs = [Counter(tokenize(t)) for t in texts]
        self.lengths = [sum(d.values()) for d in self.docs]
        self.avg = (sum(self.lengths) / len(self.lengths)) if self.lengths else 0.0
        df: Counter[str] = Counter()
        for d in self.docs:
            df.update(d.keys())
        n = len(self.docs)
        self.idf = {t: math.log(1 + (n - f + 0.5) / (f + 0.5)) for t, f in df.items()}

    def scores(self, query: str) -> list[float]:
        terms = tokenize(query)
        out = []
        for doc, length in zip(self.docs, self.lengths, strict=True):
            s = 0.0
            for t in terms:
                tf = doc.get(t, 0)
                if tf:
                    s += self.idf[t] * tf * (self.k1 + 1) / (tf + self.k1 * (1 - self.b + self.b * length / self.avg))
            out.append(s)
        return out


class MemorySchemaIndex:
    backend = "memory"

    def __init__(self) -> None:
        self._docs: list[SchemaDoc] = []
        self._matrix = np.zeros((0, 0))
        self._bm25: BM25 | None = None
        self.embedder = ""

    def replace(self, docs: list[SchemaDoc], vectors: list[list[float]], embedder: str) -> None:
        self._docs = list(docs)
        self._matrix = np.asarray(vectors, dtype=np.float64) if vectors else np.zeros((0, 0))
        self._bm25 = BM25([d.text for d in self._docs])
        self.embedder = embedder

    def add(self, docs: list[SchemaDoc], vectors: list[list[float]]) -> None:
        keep = {d.doc_id for d in docs}
        pairs = [(d, v) for d, v in zip(self._docs, self._matrix.tolist(), strict=True) if d.doc_id not in keep]
        pairs += list(zip(docs, vectors, strict=True))
        self.replace([p[0] for p in pairs], [p[1] for p in pairs], self.embedder)

    def docs(self) -> list[SchemaDoc]:
        return list(self._docs)

    def counts(self) -> dict[str, int]:
        return dict(Counter(d.kind for d in self._docs))

    def search(self, question: str, query_vector: list[float], k: int = 24) -> list[Hit]:
        if not self._docs or self._bm25 is None:
            return []
        kw = self._bm25.scores(question)
        keyword = [self._docs[i].doc_id for i in sorted(range(len(kw)), key=lambda i: (-kw[i], i)) if kw[i] > 0][
            : k * 2
        ]
        sims = cosine_matrix(query_vector, self._matrix)
        vector = [self._docs[i].doc_id for i in np.argsort(-sims, kind="stable")[: k * 2]]
        by_id = {d.doc_id: d for d in self._docs}
        return rrf_fuse(keyword, vector, by_id, k)
