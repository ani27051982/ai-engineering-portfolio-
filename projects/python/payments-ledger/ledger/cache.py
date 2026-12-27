# Redis fast path for completed idempotent responses. Postgres stays the source of truth:
# every Redis failure is counted and treated as a cache miss.
#
# Author: Animesh Kumar Dubey

"""Key: ``<prefix>idem:<sha256(scope, key)>``; value: JSON with the method, path, request
hash, status, body and content type; TTL: until the idempotency row expires. Only completed
responses are cached, so the cache never has to be invalidated: a completed response
never changes. After a failure Redis is left alone for ``PAUSE_S``, so an outage costs one
slow request every few seconds and not every request its timeouts."""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import time
from datetime import UTC, datetime
from typing import Any

from .config import Settings, redis_tls_options
from .metrics import Metrics
from .store.base import IdemRequest

logger = logging.getLogger(__name__)

PAUSE_S = 5.0


class RedisPaused(ConnectionError):
    """Redis failed a moment ago and is not asked again yet."""


class RedisIdempotencyCache:
    def __init__(self, client: Any, prefix: str, metrics: Metrics) -> None:
        self.client = client
        self.prefix = prefix
        self.metrics = metrics
        self._paused_until = 0.0

    @classmethod
    def from_settings(cls, settings: Settings, metrics: Metrics) -> RedisIdempotencyCache:
        import redis

        assert settings.redis_url
        client = redis.Redis.from_url(
            settings.redis_url,
            socket_timeout=0.5,
            socket_connect_timeout=0.5,
            health_check_interval=30,
            **redis_tls_options(settings.redis_url, settings.redis_ca_cert),
        )
        return cls(client, settings.redis_key_prefix, metrics)

    def _key(self, req: IdemRequest) -> str:
        digest = hashlib.sha256(f"{req.scope}\x00{req.key}".encode()).hexdigest()
        return f"{self.prefix}idem:{digest}"

    def get(self, req: IdemRequest) -> dict[str, Any] | None:
        try:
            self._check_pause()
            raw = self.client.get(self._key(req))
        except Exception as exc:  # noqa: BLE001 - Redis is optional; fall back to Postgres
            self._error("get", exc)
            return None
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except (ValueError, TypeError):
            return None

    def put(self, req: IdemRequest, status: int, body: str, content_type: str, expires_at: datetime) -> None:
        ttl_ms = int((expires_at - datetime.now(UTC)).total_seconds() * 1000)
        if ttl_ms <= 0:
            return
        value = json.dumps(
            {
                "method": req.method,
                "path": req.path,
                "request_hash": req.request_hash,
                "status": status,
                "body": body,
                "content_type": content_type,
            },
            separators=(",", ":"),
        )
        try:
            self._check_pause()
            self.client.set(self._key(req), value, px=ttl_ms)
        except Exception as exc:  # noqa: BLE001
            self._error("set", exc)

    def ping(self) -> None:
        self._check_pause()
        try:
            self.client.ping()
        except Exception:
            self._paused_until = time.monotonic() + PAUSE_S
            raise

    def _check_pause(self) -> None:
        if time.monotonic() < self._paused_until:
            raise RedisPaused("Redis failed a moment ago")

    def close(self) -> None:
        # Closing is best effort: a dead connection must not fail shutdown.
        with contextlib.suppress(Exception):
            self.client.close()

    def _error(self, op: str, exc: Exception) -> None:
        self.metrics.inc("ledger_redis_errors_total", op=op)  # skipped calls count too
        if isinstance(exc, RedisPaused):
            return
        self._paused_until = time.monotonic() + PAUSE_S
        logger.warning("redis %s failed, using Postgres: %s", op, type(exc).__name__)
