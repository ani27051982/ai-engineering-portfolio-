# Author: Animesh Kumar Dubey

"""Redis: answer cache, query embedding cache, corpus revision and upload rate limit.

All keys start with REDIS_PREFIX (default ``docqa:``):

* ``corpus:rev`` - an INCR counter bumped after every write that changes what retrieval
  sees (an ingest, a replacement, a re-embedding), by whichever process made it (API,
  CLI or Kafka worker). It is part of every answer key, so a corpus change makes all
  cached answers unreachable at once; they expire by TTL.
* ``answer:<sha256>`` - the /ask response body as JSON, SET with EX. The hash covers the
  normalised question, k, retrieval mode, corpus revision, generator, embedder and
  MIN_SUPPORT.
* ``emb:<embedder>:<sha256 of the text rules' version and the text>`` - a query vector as
  float32 bytes, SET with EX.
  A model gives the same vector for the same text, so this is never invalidated, only
  expired.
* ``ratelimit:upload:<key id>:<window>`` - a fixed window counter per API key, INCR and
  PEXPIRE in one Lua script so the two are atomic.

REDIS_URL may be ``rediss://`` (TLS, as managed Redis services require); REDIS_CA_CERT adds
a CA for a server certificate the system does not trust. Redis is an optimisation here,
never a dependency: every call has a short socket
timeout, and when Redis is down the cache is skipped and uploads are allowed (fail
open); the errors are counted and shown under ``cache`` in GET /health.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import threading
import time
from dataclasses import dataclass
from typing import Any

import numpy as np

from .text import TEXT_VERSION

logger = logging.getLogger(__name__)

# KEYS[1] counter key; ARGV[1] window in ms. Returns {count, ttl in ms}.
_RATE_LIMIT_LUA = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
local ttl = redis.call('PTTL', KEYS[1])
if ttl < 0 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
  ttl = tonumber(ARGV[1])
end
return {count, ttl}
"""


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def normalize_question(question: str) -> str:
    return " ".join(question.lower().split())


def key_id(api_key: str) -> str:
    """A short, non-reversible id for an API key (the key itself never reaches Redis)."""
    return _sha256(api_key)[:16]


@dataclass(frozen=True)
class RateDecision:
    allowed: bool
    limit: int
    remaining: int
    retry_after_s: int


class RedisCache:
    def __init__(self, client: Any, prefix: str = "docqa:", answer_ttl_s: int = 300,
                 embedding_ttl_s: int = 86400) -> None:
        self.client = client
        self.prefix = prefix
        self.answer_ttl_s = answer_ttl_s
        self.embedding_ttl_s = embedding_ttl_s
        self._rate_script = client.register_script(_RATE_LIMIT_LUA)
        self._lock = threading.Lock()
        self.counters = {"answer_hits": 0, "answer_misses": 0, "embedding_hits": 0,
                         "embedding_misses": 0, "revision_bumps": 0, "rate_limited": 0,
                         "errors": 0}

    @classmethod
    def from_url(cls, url: str, prefix: str = "docqa:", answer_ttl_s: int = 300,
                 embedding_ttl_s: int = 86400, timeout_s: float = 0.5,
                 ca_cert: str | None = None) -> RedisCache:
        """``rediss://`` connects over TLS and verifies the server certificate; ``ca_cert``
        (REDIS_CA_CERT, PEM text or a file path) adds a CA the system does not trust."""
        import redis

        from .config import redis_tls_options

        client = redis.Redis.from_url(url, socket_timeout=timeout_s,
                                      socket_connect_timeout=timeout_s,
                                      health_check_interval=30,
                                      **redis_tls_options(url, ca_cert))
        return cls(client, prefix, answer_ttl_s, embedding_ttl_s)

    # helpers ----------------------------------------------------------------------------

    def _count(self, name: str) -> None:
        with self._lock:
            self.counters[name] += 1

    def _error(self, what: str, exc: Exception) -> None:
        self._count("errors")
        logger.warning("redis %s failed, continuing without it: %s", what, exc)

    def key(self, *parts: str) -> str:
        return self.prefix + ":".join(parts)

    def stats(self) -> dict[str, Any]:
        with self._lock:
            counters = dict(self.counters)
        return {"prefix": self.prefix, "answer_ttl_s": self.answer_ttl_s,
                "embedding_ttl_s": self.embedding_ttl_s, **counters}

    def ping(self) -> bool:
        try:
            return bool(self.client.ping())
        except Exception:  # noqa: BLE001
            return False

    # corpus revision --------------------------------------------------------------------

    def corpus_revision(self) -> int | None:
        """The current revision, or None when Redis cannot be read (skip the cache)."""
        try:
            value = self.client.get(self.key("corpus", "rev"))
        except Exception as exc:  # noqa: BLE001
            self._error("GET corpus:rev", exc)
            return None
        return int(value) if value is not None else 0

    def bump_revision(self) -> int | None:
        try:
            value = int(self.client.incr(self.key("corpus", "rev")))
        except Exception as exc:  # noqa: BLE001
            # Cached answers stay reachable until their TTL; logged loudly for that reason.
            self._error("INCR corpus:rev (cached answers may be stale until their TTL)", exc)
            return None
        self._count("revision_bumps")
        return value

    # answers ----------------------------------------------------------------------------

    def answer_key(self, question: str, k: int, mode: str, revision: int,
                   context: str = "") -> str:
        material = json.dumps([normalize_question(question), k, mode, revision, context])
        return self.key("answer", _sha256(material))

    def get_answer(self, key: str) -> dict | None:
        try:
            raw = self.client.get(key)
        except Exception as exc:  # noqa: BLE001
            self._error("GET answer", exc)
            return None
        if raw is None:
            self._count("answer_misses")
            return None
        self._count("answer_hits")
        return json.loads(raw)

    def set_answer(self, key: str, body: dict) -> None:
        try:
            self.client.set(key, json.dumps(body, separators=(",", ":")), ex=self.answer_ttl_s)
        except Exception as exc:  # noqa: BLE001
            self._error("SET answer", exc)

    # query embeddings -------------------------------------------------------------------

    def _embedding_key(self, embedder: str, text: str) -> str:
        return self.key("emb", embedder, _sha256(f"{TEXT_VERSION}:{text}"))

    def get_embedding(self, embedder: str, text: str) -> np.ndarray | None:
        try:
            raw = self.client.get(self._embedding_key(embedder, text))
        except Exception as exc:  # noqa: BLE001
            self._error("GET emb", exc)
            return None
        if raw is None:
            self._count("embedding_misses")
            return None
        self._count("embedding_hits")
        return np.frombuffer(raw, dtype=np.float32).copy()

    def set_embedding(self, embedder: str, text: str, vector: np.ndarray) -> None:
        try:
            self.client.set(self._embedding_key(embedder, text),
                            np.asarray(vector, dtype=np.float32).tobytes(),
                            ex=self.embedding_ttl_s)
        except Exception as exc:  # noqa: BLE001
            self._error("SET emb", exc)

    # rate limit -------------------------------------------------------------------------

    def hit_rate_limit(self, name: str, ident: str, limit: int, window_s: int,
                       now: float | None = None) -> RateDecision:
        """Count one request in the current fixed window; fail open if Redis is down."""
        now = time.time() if now is None else now
        window = int(now // window_s)
        key = self.key("ratelimit", name, ident, str(window))
        try:
            count, _ = self._rate_script(keys=[key], args=[window_s * 1000])
        except Exception as exc:  # noqa: BLE001
            self._error("rate limit script", exc)
            return RateDecision(True, limit, limit, 0)
        count = int(count)
        allowed = count <= limit
        if not allowed:
            self._count("rate_limited")
        return RateDecision(allowed, limit, max(0, limit - count),
                            0 if allowed else max(1, math.ceil(window_s - now % window_s)))

    def delete_prefix(self) -> int:
        """Delete every key under the prefix (tests only; SCAN, never FLUSHALL)."""
        deleted = 0
        for key in self.client.scan_iter(match=self.prefix + "*", count=500):
            deleted += self.client.delete(key)
        return deleted


class CachedEmbedder:
    """Wraps an embedder so a repeated query text is not embedded again (for queries
    only: chunk embeddings are computed once at ingestion and stored in the database)."""

    def __init__(self, embedder: Any, cache: RedisCache) -> None:
        self.inner = embedder
        self.cache = cache

    @property
    def name(self) -> str:
        return self.inner.name

    @property
    def dim(self) -> int:
        return self.inner.dim

    def embed(self, texts: list[str]) -> np.ndarray:
        cached = [self.cache.get_embedding(self.inner.name, t) for t in texts]
        missing = [i for i, v in enumerate(cached) if v is None]
        if missing:
            fresh = self.inner.embed([texts[i] for i in missing])
            for row, i in enumerate(missing):
                cached[i] = fresh[row]
                self.cache.set_embedding(self.inner.name, texts[i], fresh[row])
        if not texts:
            return self.inner.embed([])
        return np.stack(cached).astype(np.float32)  # type: ignore[arg-type]


def build_cache(settings: Any) -> RedisCache | None:
    if not settings.redis_url:
        return None
    return RedisCache.from_url(settings.redis_url, settings.redis_prefix,
                               settings.cache_answer_ttl_s, settings.cache_embedding_ttl_s,
                               ca_cert=getattr(settings, "redis_ca_cert", None))
