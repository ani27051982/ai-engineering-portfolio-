# Author: Animesh Kumar Dubey

"""Redis settings shared by the judge cache and the run lock.

REDIS_URL selects the server and the logical database (redis://host:6379/N); every key starts with
EVALH_REDIS_PREFIX (default 'evalh:') so several projects or test runs can share one database index.
A rediss:// URL turns on TLS with certificate verification (ElastiCache in-transit encryption, Azure Cache
for Redis on 6380, Memorystore on 6378); REDIS_CA_CERT adds a CA that is not in the system trust store
(Memorystore's server CA), as PEM text or the path of a PEM file.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse


@dataclass(frozen=True)
class RedisSettings:
    url: str
    prefix: str = "evalh:"
    judge_cache: bool = True
    judge_cache_ttl_s: int = 7 * 24 * 3600
    run_lock_ttl_s: int = 120
    timeout_s: float = 2.0
    ca_cert: str | None = field(default=None, repr=False)

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> RedisSettings | None:
        url = env.get("REDIS_URL", "").strip()
        if not url:
            return None
        tls_options(url)  # fail at startup on a URL that is neither redis:// nor rediss://
        return cls(
            url=url,
            prefix=env.get("EVALH_REDIS_PREFIX", "evalh:"),
            judge_cache=env.get("EVALH_JUDGE_CACHE", "on").strip().lower() not in ("off", "0", "false", "no"),
            judge_cache_ttl_s=int(env.get("EVALH_JUDGE_CACHE_TTL_S", str(7 * 24 * 3600))),
            run_lock_ttl_s=int(env.get("EVALH_RUN_LOCK_TTL_S", "120")),
            timeout_s=float(env.get("EVALH_REDIS_TIMEOUT_S", "2")),
            ca_cert=env.get("REDIS_CA_CERT", "").strip() or None,
        )


def tls_options(url: str, ca_cert: str | None = None) -> dict[str, str]:
    """redis-py options for TLS: none for redis://, verified TLS for rediss:// (plus the CA when given)."""
    scheme = urlparse(url).scheme
    if scheme not in ("redis", "rediss"):
        raise ValueError(f"REDIS_URL must start with redis:// or rediss://, got {scheme!r}://")
    if scheme == "redis":
        return {}
    options = {"ssl_cert_reqs": "required"}
    if ca_cert:
        options["ssl_ca_data" if "-----BEGIN" in ca_cert else "ssl_ca_certs"] = ca_cert
    return options


def make_client(settings: RedisSettings) -> Any:
    import redis

    # Short timeouts: Redis is an optimisation and a guard here, never worth stalling a run for.
    return redis.Redis.from_url(settings.url, socket_timeout=settings.timeout_s,
                                socket_connect_timeout=settings.timeout_s, health_check_interval=30,
                                **tls_options(settings.url, settings.ca_cert))
