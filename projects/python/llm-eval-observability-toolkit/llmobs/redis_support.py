# Shared state in Redis (REDIS_URL), with in-memory stand-ins when it is not set:
#   * ingest rate limit per API key: fixed one-minute windows, INCR + EXPIRE in one pipeline
#   * the judge verdict cache lives in llmobs.judge (RedisVerdictCache)
# Redis being down never stops ingest: the limiter then lets requests through and logs it. RedisGate
# keeps a Redis that hangs from slowing every request: short timeouts, and a pause after a failure.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import hashlib
import logging
import threading
import time
from collections.abc import Callable
from typing import Any

log = logging.getLogger("llmobs.redis")

REDIS_TIMEOUT_S = 0.5
REDIS_PAUSE_S = 5.0


def redis_client(url: str, ca_pem: str | None = None) -> Any:
    """A client for REDIS_URL; with rediss:// and REDIS_CA_CERT (PEM text or a file path) the server
    certificate is verified against that CA, as managed Redis services with private CAs need."""
    import os

    import redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    ca_pem = ca_pem if ca_pem is not None else os.environ.get("REDIS_CA_CERT")
    extra: dict[str, Any] = {}
    if ca_pem and url.startswith("rediss://"):
        extra = {"ssl_ca_data": ca_pem} if "-----BEGIN" in ca_pem else {"ssl_ca_certs": ca_pem.strip()}
    return redis.Redis.from_url(
        url,
        socket_timeout=REDIS_TIMEOUT_S,
        socket_connect_timeout=REDIS_TIMEOUT_S,
        health_check_interval=30,
        # The client retries with a growing back-off by default; here a caller is waiting for the answer.
        retry=Retry(NoBackoff(), 0),
        **extra,
    )


class RedisPaused(Exception):
    """Redis failed a moment ago and is left alone for a few seconds."""


class RedisGate:
    """Runs calls against Redis; after a failed one the next calls fail at once for pause_s."""

    def __init__(self, client: Any, pause_s: float = REDIS_PAUSE_S, clock: Callable[[], float] = time.monotonic) -> None:
        self.client = client
        self.pause_s = pause_s
        self.clock = clock
        self._paused_until = float("-inf")

    @classmethod
    def of(cls, client: Any) -> RedisGate:
        return client if isinstance(client, RedisGate) else cls(client)

    def call(self, what: str, fn: Callable[[Any], Any]) -> Any:
        if self.clock() < self._paused_until:
            raise RedisPaused(what)
        try:
            return fn(self.client)
        except Exception as exc:
            self._paused_until = self.clock() + self.pause_s
            log.warning("redis call failed, going on without it", extra={"what": what, "error": str(exc)})
            raise


def _key_digest(key: str) -> str:
    """API keys are secrets: Redis (its keyspace, MONITOR, a dump) only sees a hash."""
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:32]


class MemoryRateLimiter:
    def __init__(self, per_minute: int, clock: Callable[[], float] = time.time) -> None:
        self.per_minute = per_minute
        self.clock = clock
        self._counts: dict[tuple[str, int], int] = {}
        self._lock = threading.Lock()

    def allow(self, key: str) -> tuple[bool, int]:
        now = self.clock()
        window = int(now // 60)
        with self._lock:
            self._counts = {k: v for k, v in self._counts.items() if k[1] >= window}
            count = self._counts.get((key, window), 0) + 1
            self._counts[(key, window)] = count
        if count > self.per_minute:
            return False, max(1, 60 - int(now % 60))
        return True, 0


class RedisRateLimiter:
    def __init__(self, client: Any, prefix: str, per_minute: int, clock: Callable[[], float] = time.time) -> None:
        self.gate = RedisGate.of(client)
        self.prefix = prefix + "ratelimit:"
        self.per_minute = per_minute
        self.clock = clock

    def allow(self, key: str) -> tuple[bool, int]:
        now = self.clock()
        window = int(now // 60)
        redis_key = f"{self.prefix}{_key_digest(key)}:{window}"

        def count_request(client: Any) -> int:
            pipe = client.pipeline()
            pipe.incr(redis_key)
            pipe.expire(redis_key, 120)
            return pipe.execute()[0]

        try:
            count = self.gate.call("rate limit", count_request)
        except Exception:  # fail open: losing telemetry is worse than briefly exceeding a soft limit
            return True, 0
        if int(count) > self.per_minute:
            return False, max(1, 60 - int(now % 60))
        return True, 0
