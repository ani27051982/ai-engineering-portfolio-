# Embedding providers behind one protocol: the deterministic hashing stand-in used offline and
# adapters for OpenAI-compatible and Voyage AI embedding endpoints over plain HTTP.
#
# Author: Animesh Kumar Dubey

"""Embedders. Every embedder returns L2 normalised float32 vectors of ``dim`` dimensions."""

from __future__ import annotations

from typing import Protocol

import httpx
import numpy as np

from .text import tokenize

FNV_OFFSET = 2166136261
FNV_PRIME = 16777619


def fnv1a_32(data: bytes) -> int:
    h = FNV_OFFSET
    for byte in data:
        h ^= byte
        h = (h * FNV_PRIME) & 0xFFFFFFFF
    return h


class Embedder(Protocol):
    name: str
    dim: int

    def embed(self, texts: list[str]) -> np.ndarray: ...


def embed_query(embedder: Embedder, text: str) -> np.ndarray:
    """The vector of one question. A provider that embeds questions and documents differently
    has its own ``embed_query``."""
    own = getattr(embedder, "embed_query", None)
    return own(text) if own is not None else embedder.embed([text])[0]


class EmbeddingError(RuntimeError):
    pass


def _normalise(m: np.ndarray) -> np.ndarray:
    norms = np.linalg.norm(m, axis=1, keepdims=True)
    norms[norms == 0] = 1.0
    return (m / norms).astype(np.float32)


class HashingEmbedder:
    """A stand-in, not a model: word unigrams (weight 1.0) and character trigrams of each word
    (weight 0.5) hashed with FNV-1a into ``dim`` signed buckets, then L2 normalised. It sees
    surface overlap only; trigrams let "notify" and "notification" share some signal."""

    def __init__(self, dim: int = 384) -> None:
        self.dim = dim
        self.name = f"hashing-stand-in-{dim}"
        self._cache: dict[str, tuple[int, float]] = {}

    def _bucket(self, feature: str) -> tuple[int, float]:
        hit = self._cache.get(feature)
        if hit is None:
            h = fnv1a_32(feature.encode("utf-8"))
            hit = (h % self.dim, -1.0 if h & 0x80000000 else 1.0)
            self._cache[feature] = hit
        return hit

    def vector(self, text: str) -> np.ndarray:
        v = np.zeros(self.dim, dtype=np.float64)
        for token in tokenize(text):
            i, s = self._bucket("w|" + token)
            v[i] += s
            padded = f"<{token}>"
            for j in range(len(padded) - 2):
                i, s = self._bucket("c|" + padded[j:j + 3])
                v[i] += 0.5 * s
        return v

    def embed(self, texts: list[str]) -> np.ndarray:
        if not texts:
            return np.zeros((0, self.dim), dtype=np.float32)
        return _normalise(np.vstack([self.vector(t) for t in texts]))


class OpenAIEmbedder:
    """POST {base}/embeddings with ``dimensions`` set, so the vectors fit the vector column.
    Works with any OpenAI-compatible endpoint (EMBEDDINGS base URL)."""

    def __init__(self, api_key: str, model: str, base_url: str, dim: int = 384, timeout: float = 60.0,
                 transport: httpx.BaseTransport | None = None) -> None:
        self.dim = dim
        self.name = f"openai:{model}:{dim}"
        self.model = model
        self._client = httpx.Client(
            base_url=base_url, timeout=timeout, transport=transport,
            headers={"Authorization": f"Bearer {api_key}"},
        )

    def embed(self, texts: list[str]) -> np.ndarray:
        if not texts:
            return np.zeros((0, self.dim), dtype=np.float32)
        try:
            r = self._client.post("/embeddings", json={"model": self.model, "input": texts,
                                                       "dimensions": self.dim})
        except httpx.HTTPError as exc:
            raise EmbeddingError(f"embeddings request failed: {type(exc).__name__}") from exc
        if r.status_code != 200:
            raise EmbeddingError(f"embeddings endpoint returned HTTP {r.status_code}")
        try:
            data = sorted(r.json()["data"], key=lambda d: d["index"])
            m = np.array([d["embedding"] for d in data], dtype=np.float64)
        except (KeyError, TypeError, ValueError) as exc:
            raise EmbeddingError("malformed embeddings response") from exc
        if m.shape != (len(texts), self.dim):
            raise EmbeddingError(f"expected {len(texts)} vectors of {self.dim}, got {m.shape}")
        return _normalise(m)


class VoyageEmbedder:
    """Voyage AI embeddings (the provider Anthropic recommends; Anthropic has no embeddings
    endpoint of its own). ``output_dimension`` must be one the model supports (``VOYAGE_DIMS``).
    Questions are sent with ``input_type`` query, the corpus with document."""

    def __init__(self, api_key: str, model: str, base_url: str, dim: int = 512, timeout: float = 60.0,
                 transport: httpx.BaseTransport | None = None) -> None:
        self.dim = dim
        self.name = f"voyage:{model}:{dim}"
        self.model = model
        self._client = httpx.Client(
            base_url=base_url, timeout=timeout, transport=transport,
            headers={"Authorization": f"Bearer {api_key}"},
        )

    def embed_query(self, text: str) -> np.ndarray:
        return self.embed([text], input_type="query")[0]

    def embed(self, texts: list[str], input_type: str = "document") -> np.ndarray:
        if not texts:
            return np.zeros((0, self.dim), dtype=np.float32)
        try:
            r = self._client.post("/embeddings", json={"model": self.model, "input": texts,
                                                       "input_type": input_type,
                                                       "output_dimension": self.dim})
        except httpx.HTTPError as exc:
            raise EmbeddingError(f"embeddings request failed: {type(exc).__name__}") from exc
        if r.status_code != 200:
            raise EmbeddingError(f"embeddings endpoint returned HTTP {r.status_code}")
        try:
            data = sorted(r.json()["data"], key=lambda d: d["index"])
            m = np.array([d["embedding"] for d in data], dtype=np.float64)
        except (KeyError, TypeError, ValueError) as exc:
            raise EmbeddingError("malformed embeddings response") from exc
        if m.shape != (len(texts), self.dim):
            raise EmbeddingError(f"expected {len(texts)} vectors of {self.dim}, got {m.shape}")
        return _normalise(m)


def build_embedder(settings) -> Embedder:
    if settings.embedder == "openai":
        if not settings.openai_api_key:
            raise EmbeddingError("EMBEDDINGS_PROVIDER=openai needs OPENAI_API_KEY")
        return OpenAIEmbedder(settings.openai_api_key, settings.openai_embed_model,
                              settings.openai_base_url, settings.embedding_dim, settings.http_timeout)
    if settings.embedder == "voyage":
        if not settings.voyage_api_key:
            raise EmbeddingError("EMBEDDINGS_PROVIDER=voyage needs VOYAGE_API_KEY")
        return VoyageEmbedder(settings.voyage_api_key, settings.voyage_model, settings.voyage_base_url,
                              settings.embedding_dim, settings.http_timeout)
    return HashingEmbedder(settings.embedding_dim)
