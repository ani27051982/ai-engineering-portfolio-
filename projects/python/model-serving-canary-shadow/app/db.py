# Author: Animesh Kumar Dubey

"""PostgreSQL connection pool and a small migration runner.

Migrations are plain numbered SQL files in ``migrations/`` (``001_name.sql``). The runner
applies the ones not yet recorded in ``schema_migrations``, each in its own transaction,
under a Postgres advisory lock so several replicas starting at once do not race. A file
that was already applied but changed on disk is an error (its checksum is stored).

psycopg is imported lazily, so the offline default never needs it.
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import postgres_sslmode

logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
_FILE = re.compile(r"^(?P<version>\d{3})_(?P<name>[a-z0-9_]+)\.sql$")
# Arbitrary constant key for pg_advisory_lock: "model-serving migrations".
_LOCK_KEY = 0x6D73_6D69
# A migration that waits for a table makes every later writer of it wait too. It gives way
# after this time, lets the others pass for a moment and tries again.
MIGRATION_LOCK_TIMEOUT_MS = 500
# A database host that vanishes without closing its connections (failover, network cut) is
# noticed after some seconds, not the minutes or hours that the operating system allows.
# Settings in the URL win.
CONNECT_DEFAULTS = {
    "connect_timeout": 5,
    "keepalives_idle": 5,
    "keepalives_interval": 2,
    "keepalives_count": 3,
    "tcp_user_timeout": 5_000,  # ms
}


class MigrationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    path: Path

    @property
    def sql(self) -> str:
        return self.path.read_text(encoding="utf-8")

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.path.read_bytes()).hexdigest()


def discover(directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    found: dict[int, Migration] = {}
    for path in sorted(directory.glob("*.sql")):
        match = _FILE.match(path.name)
        if not match:
            raise MigrationError(f"migration file name must look like 001_name.sql: {path.name}")
        version = int(match["version"])
        if version in found:
            raise MigrationError(f"two migrations with version {version:03d}")
        found[version] = Migration(version, match["name"], path)
    versions = sorted(found)
    if versions != list(range(1, len(versions) + 1)):
        raise MigrationError(f"migration versions must be 1..n without gaps, got {versions}")
    return [found[v] for v in versions]


def make_pool(database_url: str, min_size: int = 1, max_size: int = 10,
              application_name: str = "model-serving", open_wait_s: float = 10.0,
              wait_s: float = 3.0, statement_timeout_s: float = 0) -> Any:
    """A psycopg_pool.ConnectionPool. ``with pool.connection() as conn`` commits on exit; it
    raises PoolTimeout when no connection is free within ``wait_s``.
    ``statement_timeout_s`` limits every statement (0: no limit).

    The URL goes to libpq as is, so its query options apply: the Terraform DATABASE_URL
    (``postgresql://user:pass@host:5432/db?sslmode=require``) connects over TLS, and
    ``sslmode=verify-full&sslrootcert=...`` also checks the server certificate."""
    from psycopg.conninfo import conninfo_to_dict
    from psycopg_pool import ConnectionPool

    def configure(conn: Any) -> None:
        conn.execute(f"SET statement_timeout = {int(statement_timeout_s * 1000)}")
        conn.commit()

    given = conninfo_to_dict(database_url)
    logger.info("postgres pool %s: sslmode=%s", application_name, postgres_sslmode(database_url))

    pool = ConnectionPool(
        database_url,
        min_size=min_size,
        max_size=max_size,
        kwargs={"application_name": application_name,
                **{k: v for k, v in CONNECT_DEFAULTS.items() if k not in given}},
        configure=configure if statement_timeout_s else None,
        check=ConnectionPool.check_connection,  # do not hand out one that died with the server
        timeout=wait_s,
        # The pool doubles its pause between attempts. Starting over after 5 s (with the next
        # request) means that a database that is back is used within seconds, not minutes.
        reconnect_timeout=5.0,
        name=application_name,
        open=False,
    )
    pool.open(wait=True, timeout=open_wait_s)
    return pool


def _apply(conn: Any, m: Migration) -> None:
    from psycopg.errors import LockNotAvailable

    while True:
        try:
            with conn.transaction():
                conn.execute(f"SET LOCAL lock_timeout = {MIGRATION_LOCK_TIMEOUT_MS}")
                conn.execute(m.sql)
                conn.execute(
                    "INSERT INTO schema_migrations (version, name, checksum) "
                    "VALUES (%s, %s, %s)",
                    (m.version, m.name, m.checksum),
                )
            return
        except LockNotAvailable:
            logger.warning("migration %s: a table is in use; trying again", m.path.name)
            time.sleep(MIGRATION_LOCK_TIMEOUT_MS / 1000)


def migrate(pool: Any, directory: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply pending migrations; returns the file names applied in this call."""
    migrations = discover(directory)
    applied_now: list[str] = []
    with pool.connection() as conn:
        conn.autocommit = True
        (limit,) = conn.execute("SHOW statement_timeout").fetchone()
        conn.execute("SET statement_timeout = 0")  # another process may migrate for longer
        conn.execute("SELECT pg_advisory_lock(%s)", (_LOCK_KEY,))
        try:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS schema_migrations (
                       version     integer PRIMARY KEY,
                       name        text NOT NULL,
                       checksum    char(64) NOT NULL,
                       applied_at  timestamptz NOT NULL DEFAULT now()
                   )"""
            )
            done = {
                row[0]: row[1]
                for row in conn.execute("SELECT version, checksum FROM schema_migrations")
            }
            for m in migrations:
                if m.version in done:
                    if done[m.version] != m.checksum:
                        raise MigrationError(
                            f"{m.path.name} was changed after it was applied; "
                            "add a new migration instead"
                        )
                    continue
                _apply(conn, m)
                applied_now.append(m.path.name)
                logger.info("applied migration %s", m.path.name)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (_LOCK_KEY,))
            conn.execute("SELECT set_config('statement_timeout', %s, false)", (limit,))
            conn.autocommit = False
    return applied_now


def applied_versions(pool: Any) -> list[int]:
    with pool.connection() as conn:
        return [r[0] for r in conn.execute("SELECT version FROM schema_migrations ORDER BY 1")]
