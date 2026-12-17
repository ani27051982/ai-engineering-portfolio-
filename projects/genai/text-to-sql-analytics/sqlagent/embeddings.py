# Author: Animesh Kumar Dubey

"""Embedders: a deterministic hashing stand-in and OpenAI embeddings over plain HTTP.

``HashingEmbedder`` is a stand-in, not a trained model: stemmed word unigrams, bigrams
and character trigrams are hashed (BLAKE2b) into signed dimensions, log scaled and L2
normalised, so it captures surface overlap only. ``OpenAIEmbedder`` (llm/openai.py) is
used when an API key is set.
"""

from __future__ import annotations

import hashlib
import itertools
from typing import Protocol

import numpy as np

from .text import tokenize


class Embedder(Protocol):
    name: str
    dim: int

    def embed(self, texts: list[str]) -> list[list[float]]: ...


class HashingEmbedder:
    def __init__(self, dim: int = 384) -> None:
        self.dim = dim
        self.name = f"hashing-stand-in-{dim}"

    def _features(self, text: str) -> list[tuple[str, float]]:
        words = tokenize(text)
        feats: list[tuple[str, float]] = [(f"w:{w}", 1.0) for w in words]
        feats += [(f"b:{a}_{b}", 0.7) for a, b in itertools.pairwise(words)]
        for word in words:
            padded = f"#{word}#"
            feats += [(f"c:{padded[i : i + 3]}", 0.3) for i in range(len(padded) - 2)]
        return feats

    def embed_one(self, text: str) -> list[float]:
        vec = np.zeros(self.dim, dtype=np.float64)
        for feature, weight in self._features(text):
            value = int.from_bytes(hashlib.blake2b(feature.encode(), digest_size=8).digest(), "little")
            vec[value % self.dim] += (1.0 if (value >> 63) & 1 else -1.0) * weight
        vec = np.sign(vec) * np.log1p(np.abs(vec))
        norm = float(np.linalg.norm(vec))
        if norm > 0:
            vec /= norm
        return [round(float(x), 6) for x in vec]

    def embed(self, texts: list[str]) -> list[list[float]]:
        return [self.embed_one(t) for t in texts]


def cosine_matrix(query: list[float], matrix: np.ndarray) -> np.ndarray:
    if matrix.size == 0:
        return np.zeros(0)
    q = np.asarray(query, dtype=np.float64)
    qn = np.linalg.norm(q)
    norms = np.linalg.norm(matrix, axis=1)
    denom = np.where(norms * qn == 0, 1.0, norms * qn)
    return matrix @ q / denom
