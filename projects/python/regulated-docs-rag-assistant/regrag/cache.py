# Redis shared state: cached answers and query embeddings keyed by the corpus version, and a
# fixed window rate limit for /v1/ask. Every Redis error degrades to "no cache", never to a
# failed request.
#
# Author: Animesh Kumar Dubey

"""Answer cache, embedding cache and rate limiter.

Keys:

* ``<prefix>ans:<corpus_version>:<sha256(question|as_of|mode|settings)>`` - the answer body,
  JSON, TTL ``CACHE_ANSWER_TTL_S``. The corpus version is a hash of every document's content, so
  a corpus change moves every reader to new keys without a delete. ``settings`` is a short hash
  of everything that shapes an answer (generator, thresholds, citation check, chunking,
  embedder), so a changed setting never serves an answer made under the old one.
* ``<prefix>emb:<embedder>:<sha256(question)>`` - the query vector as float32 bytes.
* ``<prefix>rl:<client>:<window>`` - INCR with EXPIRE, one key per client and window.

Questions that contain personal data are refused before the cache is consulted, so they are
never used as a key or stored as a value.
"""

from __future__ import annotations

import hashlib
import json
import logging
import ssl
import threading
import time
from typing import Any

import numpy as np

from .text import normalise_question

log = logging.getLogger("regrag.cache")


def _h(*parts: str) -> str:
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()


class Cache:
    """Wraps a redis-py client (or any object with get, set, incr, expire, ping)."""

    def __init__(self, client: Any, prefix: str = "regrag:", answer_ttl_s: int = 300,
                 embedding_ttl_s: int = 86400) -> None:
        self.client = client
        self.prefix = prefix
        self.answer_ttl_s = answer_ttl_s
        self.embedding_ttl_s = embedding_ttl_s
        self.stats = {"answer_hits": 0, "answer_misses": 0, "embedding_hits": 0, "embedding_misses": 0,
                      "rate_limited": 0, "errors": 0}

    def _error(self, op: str, exc: Exception) -> None:
        self.stats["errors"] += 1
        log.warning("redis error, continuing without cache", extra={"fields": {"op": op,
                                                                               "error": type(exc).__name__}})

    def answer_key(self, question: str, as_of: str, mode: str, corpus_version: str, settings: str = "") -> str:
        return f"{self.prefix}ans:{corpus_version}:{_h(normalise_question(question), as_of, mode, settings)}"

    def get_answer(self, key: str) -> dict | None:
        try:
            raw = self.client.get(key)
            body = None if raw is None else json.loads(raw)
        except Exception as exc:  # noqa: BLE001 - any Redis failure or unreadable value means a miss
            self._error("get_answer", exc)
            return None
        self.stats["answer_misses" if body is None else "answer_hits"] += 1
        return body

    def put_answer(self, key: str, body: dict) -> None:
        try:
            self.client.set(key, json.dumps(body, separators=(",", ":")), ex=self.answer_ttl_s)
        except Exception as exc:  # noqa: BLE001
            self._error("put_answer", exc)

    def get_embedding(self, embedder: str, question: str, dim: int) -> np.ndarray | None:
        key = f"{self.prefix}emb:{embedder}:{_h(normalise_question(question))}"
        try:
            raw = self.client.get(key)
        except Exception as exc:  # noqa: BLE001
            self._error("get_embedding", exc)
            return None
        if raw is None or len(raw) != dim * 4:
            self.stats["embedding_misses"] += 1
            return None
        self.stats["embedding_hits"] += 1
        return np.frombuffer(raw, dtype=np.float32).copy()

    def put_embedding(self, embedder: str, question: str, vec: np.ndarray) -> None:
        key = f"{self.prefix}emb:{embedder}:{_h(normalise_question(question))}"
        try:
            self.client.set(key, vec.astype(np.float32).tobytes(), ex=self.embedding_ttl_s)
        except Exception as exc:  # noqa: BLE001
            self._error("put_embedding", exc)

    def allow(self, client_id: str, limit: int, window_s: int) -> tuple[bool, int]:
        """Fixed window counter. Returns (allowed, remaining). Fails open on Redis errors,
        because refusing every question when Redis is down would be worse than no limit."""
        if limit <= 0:
            return True, 0
        window = int(time.time()) // window_s
        key = f"{self.prefix}rl:{client_id}:{window}"
        try:
            n = int(self.client.incr(key))
            if n == 1:
                self.client.expire(key, window_s + 1)
        except Exception as exc:  # noqa: BLE001
            self._error("rate_limit", exc)
            return True, limit
        if n > limit:
            self.stats["rate_limited"] += 1
            return False, 0
        return True, limit - n

    def ping(self) -> bool:
        try:
            return bool(self.client.ping())
        except Exception:  # noqa: BLE001
            return False

    def describe(self) -> dict:
        return {"redis": True, "prefix": self.prefix, "answer_ttl_s": self.answer_ttl_s, **self.stats}


class LocalRateLimiter:
    """The same fixed window, in process memory, used when REDIS_URL is not set."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counts: dict[str, int] = {}
        self._window = 0

    def allow(self, client_id: str, limit: int, window_s: int) -> tuple[bool, int]:
        if limit <= 0:
            return True, 0
        window = int(time.time()) // window_s
        with self._lock:
            if window != self._window:  # counts of past windows are never read again
                self._counts, self._window = {}, window
            n = self._counts.get(client_id, 0) + 1
            self._counts[client_id] = n
        return (n <= limit), max(limit - n, 0)


def open_cache(settings) -> Cache | None:
    if not settings.redis_url:
        return None
    import redis

    # one question makes up to five calls, so a Redis that hangs must cost little each time
    kwargs: dict[str, Any] = {"socket_timeout": 0.25, "socket_connect_timeout": 0.5}
    if settings.redis_url.startswith("rediss://"):
        kwargs["ssl_cert_reqs"] = ssl.CERT_REQUIRED
        if settings.redis_ca_cert:
            # a file path, or the certificate itself (Memorystore's CA arrives as PEM text)
            pem = "BEGIN CERTIFICATE" in settings.redis_ca_cert
            kwargs["ssl_ca_data" if pem else "ssl_ca_certs"] = settings.redis_ca_cert
    client = redis.Redis.from_url(settings.redis_url, **kwargs)
    return Cache(client, settings.redis_prefix, settings.cache_answer_ttl_s, settings.cache_embedding_ttl_s)
