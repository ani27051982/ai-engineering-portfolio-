# Author: Animesh Kumar Dubey

"""Postgres connection settings and the connection pool.

Configured by DATABASE_URL (postgresql://user:pass@host:5432/db). The URL goes to libpq as is, so the
Terraform URL's ?sslmode=require makes every connection use TLS (sslmode=verify-full with sslrootcert also
checks the server certificate). EVALH_DB_SCHEMA picks the schema the
tables live in (default public); it is applied as the connection's search_path, so every query and
migration is written without schema names and tests can isolate themselves in a schema of their own.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import parse_qs, urlparse

import psycopg
from psycopg_pool import ConnectionPool

SCHEMA_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


class StoreError(RuntimeError):
    """The database is unreachable or not migrated; the command exits 5."""


@dataclass(frozen=True)
class DbSettings:
    url: str
    schema: str = "public"
    pool_max: int = 5
    connect_timeout_s: float = 10.0

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> DbSettings | None:
        url = env.get("DATABASE_URL", "").strip()
        if not url:
            return None
        schema = env.get("EVALH_DB_SCHEMA", "public").strip() or "public"
        if not SCHEMA_RE.match(schema):
            raise ValueError(f"EVALH_DB_SCHEMA must be a lower-case identifier, got {schema!r}")
        return cls(url=url, schema=schema, pool_max=int(env.get("EVALH_DB_POOL_MAX", "5")),
                   connect_timeout_s=float(env.get("EVALH_DB_CONNECT_TIMEOUT_S", "10")))

    @property
    def sslmode(self) -> str:
        """The sslmode DATABASE_URL asks for ("prefer" when it names none, as libpq does)."""
        return parse_qs(urlparse(self.url).query).get("sslmode", ["prefer"])[0]

    def describe(self) -> str:
        """The URL without its password, for log lines."""
        return re.sub(r"//([^:/@]+):[^@]*@", r"//\1:***@", self.url) + f" (schema {self.schema})"


def open_pool(settings: DbSettings) -> ConnectionPool:
    # One direct connection first: an unreachable server or bad credentials fail at once with the real
    # reason, instead of the pool retrying in the background until its timeout.
    try:
        psycopg.connect(settings.url, connect_timeout=max(1, int(settings.connect_timeout_s))).close()
    except psycopg.Error as exc:
        raise StoreError(f"cannot connect to {settings.describe()}: {str(exc).strip()}") from exc
    pool = ConnectionPool(
        settings.url,
        min_size=1,
        max_size=max(1, settings.pool_max),
        kwargs={"options": f"-c search_path={settings.schema}",
                "connect_timeout": max(1, int(settings.connect_timeout_s))},
        name="evalh",
        open=False,
    )
    try:
        pool.open(wait=True, timeout=settings.connect_timeout_s)
    except Exception as exc:  # PoolTimeout or OperationalError: nothing listening, bad credentials
        pool.close()
        raise StoreError(f"cannot connect to {settings.describe()}: {exc}") from exc
    return pool
