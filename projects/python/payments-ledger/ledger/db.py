# PostgreSQL connection pool and the small numbered-SQL migration runner (advisory lock,
# checksums, one transaction per file).
#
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
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import postgres_sslmode

logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
_FILE = re.compile(r"^(?P<version>\d{3})_(?P<name>[a-z0-9_]+)\.sql$")
# Arbitrary constant key for pg_advisory_lock: "ledger-py migrations".
_LOCK_KEY = 0x6C65_6467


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


def _utc_session(conn: Any) -> None:
    """Every pooled session works in UTC, so timestamps come back with a +00:00 offset
    (set here rather than in the URL, whose ``options`` may already carry a search_path)."""
    conn.autocommit = True
    conn.execute("SET TIME ZONE 'UTC'")
    conn.autocommit = False


def make_pool(
    database_url: str,
    min_size: int = 1,
    max_size: int = 10,
    application_name: str = "ledger-py",
    open_wait_s: float = 10.0,
) -> Any:
    """A psycopg_pool.ConnectionPool. ``with pool.connection() as conn`` commits on exit.

    The URL goes to libpq as is, so its query options apply: the Terraform DATABASE_URL
    (``postgresql://user:pass@host:5432/db?sslmode=require``) connects over TLS, and
    ``sslmode=verify-full&sslrootcert=...`` also checks the server certificate."""
    from psycopg_pool import ConnectionPool

    logger.info("postgres pool %s: sslmode=%s", application_name, postgres_sslmode(database_url))

    pool = ConnectionPool(
        database_url,
        min_size=min_size,
        max_size=max_size,
        kwargs={"application_name": application_name},
        configure=_utc_session,
        name=application_name,
        open=False,
    )
    pool.open(wait=True, timeout=open_wait_s)
    return pool


def migrate(pool: Any, directory: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply pending migrations; returns the file names applied in this call."""
    migrations = discover(directory)
    applied_now: list[str] = []
    with pool.connection() as conn:
        conn.autocommit = True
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
            done = {row[0]: row[1] for row in conn.execute("SELECT version, checksum FROM schema_migrations")}
            for m in migrations:
                if m.version in done:
                    if done[m.version] != m.checksum:
                        raise MigrationError(
                            f"{m.path.name} was changed after it was applied; add a new migration instead"
                        )
                    continue
                with conn.transaction():
                    conn.execute(m.sql)
                    conn.execute(
                        "INSERT INTO schema_migrations (version, name, checksum) VALUES (%s, %s, %s)",
                        (m.version, m.name, m.checksum),
                    )
                applied_now.append(m.path.name)
                logger.info("applied migration %s", m.path.name)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (_LOCK_KEY,))
            conn.autocommit = False
    return applied_now


def applied_versions(pool: Any) -> list[int]:
    with pool.connection() as conn:
        return [r[0] for r in conn.execute("SELECT version FROM schema_migrations ORDER BY 1")]
