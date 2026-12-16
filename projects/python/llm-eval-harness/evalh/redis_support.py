"""Redis settings shared by the judge cache and the run lock.

REDIS_URL selects the server and the logical database (redis://host:6379/N); every key starts with
EVALH_REDIS_PREFIX (default 'evalh:') so several projects or test runs can share one database index.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RedisSettings:
    url: str
    prefix: str = "evalh:"
    judge_cache: bool = True
    judge_cache_ttl_s: int = 7 * 24 * 3600
    run_lock_ttl_s: int = 120
    timeout_s: float = 2.0

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> RedisSettings | None:
        url = env.get("REDIS_URL", "").strip()
        if not url:
            return None
        return cls(
            url=url,
            prefix=env.get("EVALH_REDIS_PREFIX", "evalh:"),
            judge_cache=env.get("EVALH_JUDGE_CACHE", "on").strip().lower() not in ("off", "0", "false", "no"),
            judge_cache_ttl_s=int(env.get("EVALH_JUDGE_CACHE_TTL_S", str(7 * 24 * 3600))),
            run_lock_ttl_s=int(env.get("EVALH_RUN_LOCK_TTL_S", "120")),
            timeout_s=float(env.get("EVALH_REDIS_TIMEOUT_S", "2")),
        )


def make_client(settings: RedisSettings) -> Any:
    import redis

    # Short timeouts: Redis is an optimisation and a guard here, never worth stalling a run for.
    return redis.Redis.from_url(settings.url, socket_timeout=settings.timeout_s,
                                socket_connect_timeout=settings.timeout_s, health_check_interval=30)
