# Okapi BM25 written by hand over the in-force chunk set, plus the idf weighted support score
# that the evidence gate and the stand-in generator use.
#
# Author: Animesh Kumar Dubey

"""BM25 with the Lucene style idf ``ln(1 + (N - df + 0.5) / (df + 0.5))``."""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Sequence

from .text import QUESTION_WORDS


class BM25Index:
    def __init__(self, ids: Sequence[str], docs_terms: Sequence[list[str]], k1: float = 1.2,
                 b: float = 0.75) -> None:
        self.ids = list(ids)
        self.k1, self.b = k1, b
        self.tf = [Counter(t) for t in docs_terms]
        self.lengths = [len(t) for t in docs_terms]
        self.n = len(self.ids)
        self.avgdl = (sum(self.lengths) / self.n) if self.n else 0.0
        df: Counter[str] = Counter()
        for tf in self.tf:
            df.update(tf.keys())
        self.df = df
        self.term_sets = [set(tf) for tf in self.tf]

    def idf(self, term: str) -> float:
        df = self.df.get(term, 0)
        return math.log(1.0 + (self.n - df + 0.5) / (df + 0.5))

    def scores(self, query_terms: Sequence[str]) -> list[float]:
        terms = [t for t in dict.fromkeys(query_terms)]
        out = [0.0] * self.n
        if not self.n:
            return out
        for t in terms:
            if t not in self.df:
                continue
            idf = self.idf(t)
            for i, tf in enumerate(self.tf):
                f = tf.get(t)
                if not f:
                    continue
                norm = self.k1 * (1 - self.b + self.b * self.lengths[i] / self.avgdl)
                out[i] += idf * f * (self.k1 + 1) / (f + norm)
        return out

    def search(self, query_terms: Sequence[str], limit: int) -> list[tuple[str, float]]:
        scored = [(s, i) for i, s in enumerate(self.scores(query_terms)) if s > 0]
        # ties broken by chunk id so both implementations rank identically
        scored.sort(key=lambda x: (-x[0], self.ids[x[1]]))
        return [(self.ids[i], s) for s, i in scored[:limit]]

    def support(self, query_terms: Sequence[str], chunk_terms: set[str]) -> float:
        """Idf weighted share of the question's distinct terms (question words excluded) found in
        ``chunk_terms``. A term no chunk contains gets the largest idf, so an off-corpus word
        weighs most."""
        terms = [t for t in dict.fromkeys(query_terms) if t not in QUESTION_WORDS]
        if not terms:
            return 0.0
        weights = {t: self.idf(t) for t in terms}
        total = sum(weights.values())
        if total <= 0:
            return 0.0
        return sum(w for t, w in weights.items() if t in chunk_terms) / total
