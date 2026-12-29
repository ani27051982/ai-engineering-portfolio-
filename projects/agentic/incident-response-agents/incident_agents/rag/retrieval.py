# Author: Animesh Kumar Dubey

"""Hybrid retrieval for runbooks and past incidents: BM25 plus vectors, fused by RRF.

Used in process (the offline default) and as the reference for the Postgres path, which runs the
keyword side as full-text search and the vector side in pgvector and fuses with the same ``rrf``.
"""

from __future__ import annotations

import copy
import hashlib
import math
import re
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx
import numpy as np

from ..llm.base import LLMError

_TOKEN = re.compile(r"[a-z0-9]+(?:[-_.][a-z0-9]+)*")
STOPWORDS = frozenset(
    """
    a an and are as at be by for from has have in is it its of on or that the this to was were
    will with when what which who how not no do does can after before into than then there these
    those
    """.split()
)


def stem(word: str) -> str:
    for suffix in ("ing", "ed", "es", "s"):
        if len(word) > len(suffix) + 3 and word.endswith(suffix):
            return word[: -len(suffix)]
    return word


def tokenize(text: str) -> list[str]:
    out = []
    for tok in _TOKEN.findall(text.lower()):
        # keep compound identifiers (db_pool_exhaustion) and their parts
        parts = re.split(r"[-_.]", tok) if re.search(r"[-_.]", tok) else []
        for t in [tok, *parts]:
            if t and t not in STOPWORDS:
                out.append(stem(t))
    return out


class Embedder(Protocol):
    name: str
    dim: int

    def embed(self, texts: Sequence[str]) -> np.ndarray: ...


class HashingEmbedder:
    """Stand-in embedder, not a trained model: hashed word unigrams, bigrams and character
    trigrams, signed, log scaled and L2 normalised. It captures surface overlap only."""

    def __init__(self, dim: int = 384) -> None:
        self.dim = dim
        self.name = f"hashing-stand-in-{dim}"

    def _features(self, text: str) -> Counter[str]:
        words = tokenize(text)
        feats: Counter[str] = Counter(f"w:{w}" for w in words)
        feats.update(f"b:{a}_{b}" for a, b in zip(words, words[1:], strict=False))
        for w in words:
            padded = f"#{w}#"
            feats.update(f"c:{padded[i : i + 3]}" for i in range(len(padded) - 2))
        return feats

    def embed(self, texts: Sequence[str]) -> np.ndarray:
        out = np.zeros((len(texts), self.dim), dtype=np.float32)
        for row, text in enumerate(texts):
            for feat, count in self._features(text).items():
                digest = hashlib.blake2b(feat.encode(), digest_size=8).digest()
                idx = int.from_bytes(digest[:4], "little") % self.dim
                sign = 1.0 if digest[4] & 1 else -1.0
                weight = 0.5 if feat.startswith("c:") else 1.0
                out[row, idx] += sign * weight * (1.0 + math.log(count))
            norm = np.linalg.norm(out[row])
            if norm > 0:
                out[row] /= norm
        return out


class OpenAIEmbedder:
    """OpenAI embeddings over httpx; ``dimensions`` keeps vectors at the column size."""

    def __init__(
        self,
        api_key: str,
        model: str = "text-embedding-3-small",
        dim: int = 384,
        base_url: str = "https://api.openai.com/v1",
        client: httpx.Client | None = None,
        timeout: float = 60.0,
    ) -> None:
        self.dim = dim
        self.model = model
        self.name = f"openai:{model}:{dim}"
        self._url = f"{base_url.rstrip('/')}/embeddings"
        self._headers = {"Authorization": f"Bearer {api_key}"}
        self._client = client or httpx.Client(timeout=timeout)

    def embed(self, texts: Sequence[str]) -> np.ndarray:
        try:
            resp = self._client.post(
                self._url,
                headers=self._headers,
                json={"model": self.model, "input": list(texts), "dimensions": self.dim},
            )
        except httpx.HTTPError as exc:
            raise LLMError(f"OpenAI embeddings: {type(exc).__name__}") from exc
        if resp.status_code != 200:
            raise LLMError(f"OpenAI embeddings returned HTTP {resp.status_code}")
        rows = sorted(resp.json()["data"], key=lambda r: r["index"])
        arr = np.asarray([r["embedding"] for r in rows], dtype=np.float32)
        norms = np.linalg.norm(arr, axis=1, keepdims=True)
        return arr / np.where(norms == 0, 1, norms)


class BM25:
    def __init__(self, docs: Sequence[Sequence[str]], k1: float = 1.5, b: float = 0.75) -> None:
        self.k1, self.b = k1, b
        self.tfs = [Counter(d) for d in docs]
        self.lens = [len(d) for d in docs]
        self.avgdl = (sum(self.lens) / len(self.lens)) if self.lens else 0.0
        df: Counter[str] = Counter()
        for tf in self.tfs:
            df.update(tf.keys())
        n = len(docs)
        self.idf = {t: math.log(1 + (n - d + 0.5) / (d + 0.5)) for t, d in df.items()}

    def scores(self, query: Sequence[str]) -> list[float]:
        out = []
        for tf, dl in zip(self.tfs, self.lens, strict=True):
            s = 0.0
            for t in set(query):
                f = tf.get(t, 0)
                if f:
                    denom = f + self.k1 * (1 - self.b + self.b * dl / (self.avgdl or 1))
                    s += self.idf.get(t, 0.0) * f * (self.k1 + 1) / denom
            out.append(s)
        return out


def rrf(
    rankings: dict[str, list[str]], k: int = 60, weights: dict[str, float] | None = None
) -> list[tuple[str, float, dict[str, int]]]:
    """Reciprocal Rank Fusion: score(d) = sum over rankers of w / (k + rank)."""
    scores: dict[str, float] = {}
    ranks: dict[str, dict[str, int]] = {}
    for ranker, ids in rankings.items():
        w = (weights or {}).get(ranker, 1.0)
        for rank, doc_id in enumerate(ids, start=1):
            scores[doc_id] = scores.get(doc_id, 0.0) + w / (k + rank)
            ranks.setdefault(doc_id, {})[ranker] = rank
    return sorted(((d, s, ranks[d]) for d, s in scores.items()), key=lambda x: (-x[1], x[0]))


@dataclass
class Doc:
    id: str
    title: str
    text: str
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass
class Hit:
    doc: Doc
    score: float
    ranks: dict[str, int]


class HybridIndex:
    """In-memory BM25 + cosine index with RRF fusion."""

    def __init__(self, docs: Sequence[Doc], embedder: Embedder, candidates: int = 20) -> None:
        self.docs = list(docs)
        self.embedder = embedder
        self.candidates = candidates
        self._bm25 = BM25([tokenize(f"{d.title} {d.text}") for d in self.docs])
        self._vectors = (
            embedder.embed([f"{d.title}\n{d.text}" for d in self.docs])
            if self.docs
            else np.zeros((0, embedder.dim), dtype=np.float32)
        )

    def copy(self) -> HybridIndex:
        """An index that can grow on its own (``add`` replaces the shared parts)."""
        other = copy.copy(self)
        other.docs = list(self.docs)
        return other

    def add(self, doc: Doc) -> None:
        self.docs.append(doc)
        self._bm25 = BM25([tokenize(f"{d.title} {d.text}") for d in self.docs])
        vec = self.embedder.embed([f"{doc.title}\n{doc.text}"])
        self._vectors = np.vstack([self._vectors, vec])

    def search(self, query: str, k: int = 3) -> list[Hit]:
        if not self.docs:
            return []
        bm = self._bm25.scores(tokenize(query))
        keyword = [self.docs[i].id for i in np.argsort(bm)[::-1][: self.candidates] if bm[i] > 0]
        qv = self.embedder.embed([query])[0]
        cos = self._vectors @ qv
        vector = [self.docs[i].id for i in np.argsort(cos)[::-1][: self.candidates]]
        by_id = {d.id: d for d in self.docs}
        fused = rrf({"keyword": keyword, "vector": vector})
        return [Hit(by_id[d], round(s, 6), r) for d, s, r in fused[:k]]
