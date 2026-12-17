# Shared state in Redis (REDIS_URL), with in-memory stand-ins when it is not set:
#   * ingest rate limit per API key: fixed one-minute windows, INCR + EXPIRE in one pipeline
#   * alert dedup locks: SET NX EX on (fingerprint, transition, alert id), so two alert engine
#     replicas that see the same transition write and publish it once
#   * the judge verdict cache lives in llmobs.judge (RedisVerdictCache)
# Redis being down never stops ingest: the limiter then lets requests through and logs it.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from typing import Any

log = logging.getLogger("llmobs.redis")


def redis_client(url: str, ca_pem: str | None = None) -> Any:
    """A client for REDIS_URL; with rediss:// and REDIS_CA_CERT (PEM) the server certificate is
    verified against that CA, as managed Redis services with private CAs need."""
    import os

    import redis

    ca_pem = ca_pem if ca_pem is not None else os.environ.get("REDIS_CA_CERT")
    extra: dict[str, Any] = {"ssl_ca_data": ca_pem} if ca_pem and url.startswith("rediss://") else {}
    return redis.Redis.from_url(url, socket_timeout=2, socket_connect_timeout=2, health_check_interval=30, **extra)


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
        self.client = client
        self.prefix = prefix + "ratelimit:"
        self.per_minute = per_minute
        self.clock = clock

    def allow(self, key: str) -> tuple[bool, int]:
        now = self.clock()
        window = int(now // 60)
        redis_key = f"{self.prefix}{key}:{window}"
        try:
            pipe = self.client.pipeline()
            pipe.incr(redis_key)
            pipe.expire(redis_key, 120)
            count, _ = pipe.execute()
        except Exception as exc:
            # Fail open: losing telemetry is worse than briefly exceeding a soft limit.
            log.warning("rate limiter unavailable, allowing the request", extra={"error": str(exc)})
            return True, 0
        if int(count) > self.per_minute:
            return False, max(1, 60 - int(now % 60))
        return True, 0


class MemoryLocks:
    def __init__(self) -> None:
        self._keys: set[str] = set()
        self._lock = threading.Lock()

    def acquire(self, key: str, ttl_s: int) -> bool:
        with self._lock:
            if key in self._keys:
                return False
            self._keys.add(key)
            return True


class RedisLocks:
    def __init__(self, client: Any, prefix: str) -> None:
        self.client = client
        self.prefix = prefix + "lock:"

    def acquire(self, key: str, ttl_s: int) -> bool:
        try:
            return bool(self.client.set(self.prefix + key, "1", nx=True, ex=ttl_s))
        except Exception as exc:
            # The database's unique (alert_id, state) row still stops a double publish.
            log.warning("alert lock unavailable, relying on the database constraint", extra={"error": str(exc)})
            return True
