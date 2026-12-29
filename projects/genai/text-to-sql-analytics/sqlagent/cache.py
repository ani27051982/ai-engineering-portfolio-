# Author: Animesh Kumar Dubey

"""Caches and rate limits: Redis when REDIS_URL is set, in-process otherwise.

* LLM response cache: ``sql:llm:{model}:{prompt version}:{sha256(prompt)}``. A new prompt
  version or a different rendered prompt is a miss, so a prompt change never serves an
  old answer.
* Query result cache: ``sql:result:{data version}:{sha256(normalised SQL)}``. The key is
  the SQL the guard approved (tenant filter and LIMIT included, so two tenants never
  share an entry) plus the warehouse data version, so a reload never serves old rows.
* Recent answers: ``sql:ask:{query id}``, so ``POST /feedback`` can find the question
  and SQL it rates on any replica.
* Rate limit: a fixed window counter per user (or API key), INCR and PEXPIRE in one Lua
  script so the window always gets its expiry.

Every Redis call has a short timeout and fails open: with Redis down, results are not
cached and requests are not limited. After a timeout Redis is left alone for a few seconds,
so a host that stopped answering does not add the timeout to every call of every request.
"""

from __future__ import annotations

import hashlib
import logging
import threading
import time
from dataclasses import dataclass
from typing import Any, Protocol

import redis

from .config import parse_redis_url

logger = logging.getLogger(__name__)


class Cache(Protocol):
    backend: str

    def get(self, key: str) -> str | None: ...
    def set(self, key: str, value: str, ttl_s: int) -> None: ...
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
            self._make_room(key)
            self._data[key] = (value, self._clock() + ttl_s)

    def _make_room(self, key: str) -> None:
        if key not in self._data and len(self._data) >= self._max:
            del self._data[min(self._data, key=lambda k: self._data[k][1])]

    def incr_window(self, key: str, window_ms: int) -> int:
        with self._lock:
            now = self._clock()
            value, expires = self._data.get(key, ("0", now + window_ms / 1000))
            if expires <= now:
                value, expires = "0", now + window_ms / 1000
            count = int(value) + 1
            self._make_room(key)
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
    REST_S = 5.0

    def __init__(
        self, url: str, prefix: str = "sql:", timeout_s: float = 0.5, client: Any = None, ca_cert: str | None = None
    ) -> None:
        self.prefix = prefix
        self.client = client or redis.Redis.from_url(url, **redis_options(url, timeout_s, ca_cert))
        self._incr = self.client.register_script(_INCR_WINDOW)
        self.errors = 0
        self._resting_until = 0.0

    def _key(self, key: str) -> str:
        return f"{self.prefix}{key}"

    def _resting(self) -> bool:
        return time.monotonic() < self._resting_until

    def get(self, key: str) -> str | None:
        if self._resting():
            return None
        try:
            return self.client.get(self._key(key))
        except Exception as exc:  # fail open
            self._error("get", exc)
            return None

    def set(self, key: str, value: str, ttl_s: int) -> None:
        if self._resting():
            return
        try:
            self.client.set(self._key(key), value, ex=max(1, int(ttl_s)))
        except Exception as exc:
            self._error("set", exc)

    def incr_window(self, key: str, window_ms: int) -> int:
        if self._resting():
            return 0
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
        if isinstance(exc, TimeoutError | redis.TimeoutError):
            self._resting_until = time.monotonic() + self.REST_S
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


def open_cache(redis_url: str | None, prefix: str = "sql:", ca_cert: str | None = None) -> Cache:
    if redis_url:
        return RedisCache(redis_url, prefix, ca_cert=ca_cert)
    return MemoryCache()


def result_key(data_version: str, normalized_sql: str) -> str:
    return f"result:{data_version}:{hashlib.sha256(normalized_sql.encode()).hexdigest()}"


def ask_key(query_id: str) -> str:
    return f"ask:{query_id}"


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
