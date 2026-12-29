# Author: Animesh Kumar Dubey

"""Caches and rate limits: Redis when REDIS_URL is set, in-process otherwise.

* LLM response cache: ``kg:llm:{model}:{prompt version}:{sha256(prompt)}``. A new prompt
  version or a different rendered prompt is a miss, so a prompt change never serves an
  old answer.
* Query answer cache: ``kg:answer:{revision key}:{sha256(answer settings)}:{mode}:{sha256(question)}``.
  Every graph or community rebuild gives the store a new random revision key, so cached
  answers never outlive the graph they were computed on, also when several stores share one
  Redis. The answer settings are the generator, the prompt versions and the query settings.
* Rate limit: a fixed window counter per valid API key (or client address), INCR and PEXPIRE
  in one Lua script so the window always gets its expiry.

Every Redis call has a short timeout and fails open: with Redis down, answers are not
cached and requests are not limited, and the errors are counted for /metrics.
"""

from __future__ import annotations

import hashlib
import logging
import threading
import time
from dataclasses import dataclass
from typing import Any, Protocol

from .config import parse_redis_url

logger = logging.getLogger(__name__)


class Cache(Protocol):
    backend: str

    def get(self, key: str) -> str | None: ...
    def set(self, key: str, value: str, ttl_s: int) -> None: ...
    def delete(self, key: str) -> None: ...
    def incr_window(self, key: str, window_ms: int) -> int: ...
    def ping(self) -> bool: ...


class MemoryCache:
    backend = "memory"

    def __init__(self, max_items: int = 10_000, clock: Any = time.monotonic) -> None:
        self._data: dict[str, tuple[str, float]] = {}
        self._lock = threading.Lock()
        self._max = max_items
        self._clock = clock

    def get(self, key: str) -> str | None:
        with self._lock:
            item = self._data.get(key)
            if item is None:
                return None
            value, expires = item
            if expires <= self._clock():
                del self._data[key]
                return None
            return value

    def set(self, key: str, value: str, ttl_s: int) -> None:
        with self._lock:
            if len(self._data) >= self._max:
                oldest = min(self._data, key=lambda k: self._data[k][1])
                del self._data[oldest]
            self._data[key] = (value, self._clock() + ttl_s)

    def delete(self, key: str) -> None:
        with self._lock:
            self._data.pop(key, None)

    def incr_window(self, key: str, window_ms: int) -> int:
        with self._lock:
            now = self._clock()
            value, expires = self._data.get(key, ("0", now + window_ms / 1000))
            if expires <= now:
                value, expires = "0", now + window_ms / 1000
            count = int(value) + 1
            self._data[key] = (str(count), expires)
            return count

    def ping(self) -> bool:
        return True


_INCR_WINDOW = """
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
return n
"""


class RedisCache:
    backend = "redis"

    def __init__(
        self, url: str, prefix: str = "kg:", timeout_s: float = 0.5, client: Any = None, ca_cert: str | None = None
    ) -> None:
        import redis

        self.prefix = prefix
        self.client = client or redis.Redis.from_url(url, **redis_options(url, timeout_s, ca_cert))
        self._incr = self.client.register_script(_INCR_WINDOW)
        self.errors = 0

    def _key(self, key: str) -> str:
        return f"{self.prefix}{key}"

    def get(self, key: str) -> str | None:
        try:
            return self.client.get(self._key(key))
        except Exception as exc:  # fail open
            self._error("get", exc)
            return None

    def set(self, key: str, value: str, ttl_s: int) -> None:
        try:
            self.client.set(self._key(key), value, ex=max(1, int(ttl_s)))
        except Exception as exc:
            self._error("set", exc)

    def delete(self, key: str) -> None:
        try:
            self.client.delete(self._key(key))
        except Exception as exc:
            self._error("delete", exc)

    def incr_window(self, key: str, window_ms: int) -> int:
        try:
            return int(self._incr(keys=[self._key(key)], args=[int(window_ms)]))
        except Exception as exc:
            self._error("incr", exc)
            return 0

    def ping(self) -> bool:
        try:
            return bool(self.client.ping())
        except Exception:
            return False

    def _error(self, op: str, exc: Exception) -> None:
        self.errors += 1
        if self.errors <= 3 or self.errors % 100 == 0:
            logger.warning("redis %s failed (%d errors so far): %s", op, self.errors, exc)


def redis_options(url: str, timeout_s: float = 0.5, ca_cert: str | None = None) -> dict[str, Any]:
    """Client options for a REDIS_URL. ``rediss://`` turns on TLS (ElastiCache in-transit
    encryption, Azure Cache for Redis on 6380, Memorystore with TLS); ``ca_cert`` is a PEM
    CA bundle for a server certificate that is not in the system trust store (Memorystore
    hands one out, delivered as REDIS_CA_CERT)."""
    options: dict[str, Any] = {
        "socket_timeout": timeout_s,
        "socket_connect_timeout": timeout_s,
        "decode_responses": True,
    }
    if parse_redis_url(url).tls:
        options["ssl_cert_reqs"] = "required"
        if ca_cert:
            options["ssl_ca_data"] = ca_cert
    return options


def open_cache(redis_url: str | None, prefix: str = "kg:", ca_cert: str | None = None) -> Cache:
    if redis_url:
        return RedisCache(redis_url, prefix, ca_cert=ca_cert)
    return MemoryCache()


def answer_key(revision: str, answered_with: str, mode: str, question: str) -> str:
    # capitals matter further on (the guard for names in the question), except the very first
    normalised = " ".join(question.split())
    normalised = normalised[:1].lower() + normalised[1:]
    settings = hashlib.sha256(answered_with.encode()).hexdigest()[:12]
    return f"answer:{revision}:{settings}:{mode}:{hashlib.sha256(normalised.encode()).hexdigest()}"


@dataclass(frozen=True)
class RateDecision:
    allowed: bool
    limit: int
    remaining: int
    retry_after_s: int


class RateLimiter:
    def __init__(self, cache: Cache, limit_per_minute: int, window_s: int = 60, clock: Any = time.time) -> None:
        self.cache = cache
        self.limit = limit_per_minute
        self.window_s = window_s
        self.clock = clock

    def check(self, subject: str) -> RateDecision:
        if self.limit <= 0:
            return RateDecision(True, 0, 0, 0)
        now = self.clock()
        window = int(now // self.window_s)
        digest = hashlib.sha256(subject.encode()).hexdigest()[:16]  # never store the raw key
        count = self.cache.incr_window(f"rl:{digest}:{window}", self.window_s * 1000)
        if count == 0:  # the cache failed: fail open
            return RateDecision(True, self.limit, self.limit, 0)
        remaining = max(0, self.limit - count)
        retry = int((window + 1) * self.window_s - now) + 1
        return RateDecision(count <= self.limit, self.limit, remaining, retry if count > self.limit else 0)
