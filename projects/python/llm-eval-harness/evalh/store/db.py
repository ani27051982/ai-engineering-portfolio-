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
from typing import Any

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg_pool import ConnectionPool

SCHEMA_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
# Used where DATABASE_URL names no value of its own: a database host that vanishes without closing its
# connections then costs seconds, not the operating system's quarter of an hour.
TCP_TIMEOUTS = {"keepalives_idle": 30, "keepalives_interval": 10, "keepalives_count": 3, "tcp_user_timeout": 30_000}


class StoreError(RuntimeError):
    """The database is unreachable or not migrated; the command exits 5."""


@dataclass(frozen=True)
class DbSettings:
    url: str
    schema: str = "public"
    pool_max: int = 5
    connect_timeout_s: float = 10.0
    pool_timeout_s: float = 30.0       # how long a caller waits for a connection
    tcp_user_timeout_ms: int = TCP_TIMEOUTS["tcp_user_timeout"]
    statement_timeout_ms: int = 0      # 0: none, a migration may take its time

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> DbSettings | None:
        url = env.get("DATABASE_URL", "").strip()
        if not url:
            return None
        schema = env.get("EVALH_DB_SCHEMA", "public").strip() or "public"
        if not SCHEMA_RE.match(schema):
            raise ValueError(f"EVALH_DB_SCHEMA must be a lower-case identifier, got {schema!r}")
        try:
            parts = conninfo_to_dict(url)
        except psycopg.Error:  # its message quotes the URL
            raise ValueError("DATABASE_URL is not a connection string libpq can read") from None
        if any("@" in str(parts.get(key) or "") for key in ("host", "port", "dbname")):
            raise ValueError("DATABASE_URL: write @ and / in the user name or password as %40 and %2F")
        return cls(url=url, schema=schema, pool_max=int(env.get("EVALH_DB_POOL_MAX", "5")),
                   connect_timeout_s=float(env.get("EVALH_DB_CONNECT_TIMEOUT_S", "10")))

    @property
    def sslmode(self) -> str:
        """The sslmode DATABASE_URL asks for ("prefer" when it names none, as libpq does)."""
        return str(self._parts().get("sslmode") or "prefer")

    def describe(self) -> str:
        """The URL without its password, for log lines. Built from the parts libpq reads, never by editing the
        URL, so no form of writing the password ends up in a log."""
        p = self._parts()
        host = str(p.get("host") or "").rpartition("@")[2]
        port = f":{p['port']}" if p.get("port") else ""
        user = f"{p.get('user') or ''}{':***' if p.get('password') else ''}"
        return (f"postgresql://{user}{'@' if user else ''}{host}{port}/"
                f"{str(p.get('dbname') or '').rpartition('@')[2]} (schema {self.schema})")

    def _parts(self) -> dict[str, Any]:
        try:
            return conninfo_to_dict(self.url)
        except psycopg.Error:
            return {}

    def connection_kwargs(self) -> dict[str, Any]:
        """Schema and timeouts. What the URL sets itself wins, except the connect timeout and the schema."""
        given = self._parts()
        tcp = {**TCP_TIMEOUTS, "tcp_user_timeout": self.tcp_user_timeout_ms}
        return {**{k: v for k, v in tcp.items() if k not in given},
                "options": f"-c search_path={self.schema} -c statement_timeout={self.statement_timeout_ms}",
                "connect_timeout": max(1, int(self.connect_timeout_s))}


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
        timeout=settings.pool_timeout_s,
        kwargs=settings.connection_kwargs(),
        # Tests a connection before it is handed out: the server, a proxy or a failover may have closed it
        # while it was idle, for example during a long run whose results are the first write.
        check=ConnectionPool.check_connection,
        name="evalh",
        open=False,
    )
    try:
        pool.open(wait=True, timeout=settings.connect_timeout_s)
    except Exception as exc:  # PoolTimeout or OperationalError: nothing listening, bad credentials
        pool.close()
        raise StoreError(f"cannot connect to {settings.describe()}: {exc}") from exc
    return pool
