# Author: Animesh Kumar Dubey

"""Okapi BM25 over pre-tokenised documents."""

from __future__ import annotations

import math
from collections import Counter

import numpy as np


class BM25:
    """Okapi BM25 with the Lucene style idf, ln(1 + (N - df + 0.5) / (df + 0.5)).

    score(q, d) = sum over query terms t of
        idf(t) * tf(t, d) * (k1 + 1) / (tf(t, d) + k1 * (1 - b + b * |d| / avgdl))
    """

    def __init__(self, docs: list[list[str]], k1: float = 1.5, b: float = 0.75) -> None:
        if k1 < 0 or not 0 <= b <= 1:
            raise ValueError("BM25 needs k1 >= 0 and 0 <= b <= 1")
        self.k1, self.b = k1, b
        self.n_docs = len(docs)
        self.doc_len = np.array([len(d) for d in docs], dtype=np.float64)
        self.avgdl = float(self.doc_len.mean()) if self.n_docs and self.doc_len.sum() else 1.0
        self.df: Counter[str] = Counter()
        self.postings: dict[str, list[tuple[int, int]]] = {}
        for i, doc in enumerate(docs):
            for term, tf in Counter(doc).items():
                self.df[term] += 1
                self.postings.setdefault(term, []).append((i, tf))

    def idf(self, term: str) -> float:
        df = self.df.get(term, 0)
        return math.log(1.0 + (self.n_docs - df + 0.5) / (df + 0.5))

    def scores(self, query: list[str]) -> np.ndarray:
        scores = np.zeros(self.n_docs, dtype=np.float64)
        norm = self.k1 * (1.0 - self.b + self.b * self.doc_len / self.avgdl)
        for term in set(query):
            postings = self.postings.get(term)
            if not postings:
                continue
            idx = np.fromiter((p[0] for p in postings), dtype=np.int64, count=len(postings))
            tf = np.fromiter((p[1] for p in postings), dtype=np.float64, count=len(postings))
            scores[idx] += self.idf(term) * tf * (self.k1 + 1.0) / (tf + norm[idx])
        return scores

    def top(self, query: list[str], n: int) -> list[tuple[int, float]]:
        """Best ``n`` documents with a positive score, highest first (ties by index)."""
        scores = self.scores(query)
        order = sorted((i for i in np.flatnonzero(scores > 0)), key=lambda i: (-scores[i], i))
        return [(int(i), float(scores[i])) for i in order[:n]]
