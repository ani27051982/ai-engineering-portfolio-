# Author: Animesh Kumar Dubey

"""Embedders: a deterministic offline stand-in and an OpenAI adapter over plain HTTP."""

from __future__ import annotations

import hashlib
from typing import Protocol

import httpx
import numpy as np

from .config import Settings
from .text import tokenize, words


class EmbeddingError(RuntimeError):
    """The embedding model could not be reached or gave no usable vectors."""


class Embedder(Protocol):
    name: str
    dim: int

    def embed(self, texts: list[str]) -> np.ndarray:
        """Return a float32 array of shape (len(texts), dim) with L2 normalised rows."""
        ...


def l2_normalize(matrix: np.ndarray) -> np.ndarray:
    norms = np.linalg.norm(matrix, axis=1, keepdims=True)
    norms[norms == 0] = 1.0
    return (matrix / norms).astype(np.float32)


class HashingEmbedder:
    """Stand-in embedder, not a trained model.

    Feature hashing of stemmed word unigrams, word bigrams and character trigrams into
    a fixed number of dimensions, with a hash derived sign, log scaled counts and L2
    normalisation. It captures surface overlap (including partial word overlap through
    trigrams) but no meaning, and it is fully deterministic, so tests and CI can run
    without any network access.
    """

    def __init__(self, dim: int = 1024) -> None:
        self.dim = dim
        self.name = f"hashing-stand-in-{dim}"

    def _features(self, text: str) -> list[tuple[str, float]]:
        terms = tokenize(text)
        feats = [(f"w:{w}", 1.0) for w in terms]
        feats += [(f"b:{a}_{b}", 0.7) for a, b in zip(terms, terms[1:])]
        for word in words(text):
            padded = f"#{word}#"
            feats += [(f"c:{padded[i:i + 3]}", 0.3) for i in range(len(padded) - 2)]
        return feats

    def _vector(self, text: str) -> np.ndarray:
        vec = np.zeros(self.dim, dtype=np.float64)
        for feature, weight in self._features(text):
            digest = hashlib.blake2b(feature.encode(), digest_size=8).digest()
            value = int.from_bytes(digest, "little")
            sign = 1.0 if value & 1 else -1.0
            vec[(value >> 1) % self.dim] += sign * weight
        return np.sign(vec) * np.log1p(np.abs(vec))

    def embed(self, texts: list[str]) -> np.ndarray:
        if not texts:
            return np.zeros((0, self.dim), dtype=np.float32)
        return l2_normalize(np.stack([self._vector(t) for t in texts]))


class OpenAIEmbedder:
    """OpenAI embeddings endpoint called with httpx, no SDK."""

    def __init__(
        self,
        api_key: str,
        model: str = "text-embedding-3-small",
        base_url: str = "https://api.openai.com/v1",
        client: httpx.Client | None = None,
        batch_size: int = 64,
        timeout: float = 60.0,
    ) -> None:
        self.model = model
        self.name = f"openai:{model}"
        self.dim = 0  # known after the first call
        self._url = f"{base_url.rstrip('/')}/embeddings"
        self._headers = {"Authorization": f"Bearer {api_key}"}
        self._client = client or httpx.Client(timeout=timeout)
        self._batch_size = batch_size

    def embed(self, texts: list[str]) -> np.ndarray:
        rows: list[list[float]] = []
        for i in range(0, len(texts), self._batch_size):
            batch = texts[i:i + self._batch_size]
            rows.extend(self._embed_batch(batch))
        if not rows:
            return np.zeros((0, self.dim), dtype=np.float32)
        try:
            matrix = l2_normalize(np.asarray(rows, dtype=np.float32))
        except (TypeError, ValueError) as exc:
            raise EmbeddingError("OpenAI returned vectors of different lengths") from exc
        self.dim = matrix.shape[1]
        return matrix

    def _embed_batch(self, batch: list[str]) -> list[list[float]]:
        try:
            resp = self._client.post(
                self._url, headers=self._headers, json={"model": self.model, "input": batch}
            )
        except httpx.HTTPError as exc:
            raise EmbeddingError(f"OpenAI request failed: {type(exc).__name__}: {exc}") from exc
        if resp.status_code != 200:
            raise EmbeddingError(f"OpenAI returned HTTP {resp.status_code}: {resp.text[:200]}")
        try:
            data = sorted(resp.json()["data"], key=lambda item: item["index"])
            vectors = [item["embedding"] for item in data]
        except (KeyError, TypeError, ValueError) as exc:
            raise EmbeddingError("unexpected OpenAI embeddings response") from exc
        if len(vectors) != len(batch):
            raise EmbeddingError(f"OpenAI returned {len(vectors)} vectors for {len(batch)} texts")
        return vectors


def build_embedder(settings: Settings, client: httpx.Client | None = None) -> Embedder:
    if settings.resolved_embeddings_provider() == "openai":
        if not settings.openai_api_key:
            raise ValueError("EMBEDDINGS_PROVIDER=openai needs OPENAI_API_KEY")
        return OpenAIEmbedder(
            settings.openai_api_key,
            settings.openai_embed_model,
            settings.openai_base_url,
            client=client,
            timeout=settings.http_timeout,
        )
    return HashingEmbedder()
