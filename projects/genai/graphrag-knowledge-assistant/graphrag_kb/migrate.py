# Author: Animesh Kumar Dubey

"""A small migration runner for numbered SQL files (graphrag_kb/migrations/NNN_name.sql).

Applied versions are recorded in ``schema_migrations`` with the SHA-256 of the file as
written, so an edited migration is reported instead of silently diverging. Each file
runs in its own transaction (DDL is transactional in Postgres), and a session advisory
lock keeps an API and a worker that start together from applying a file twice.

``${EMBEDDING_DIM}`` in a file is replaced by the configured embedding dimension, since
pgvector columns and their HNSW indexes need a fixed dimension.

    python -m graphrag_kb migrate          # uses DATABASE_URL, DB_SCHEMA, EMBEDDING_DIM
"""

from __future__ import annotations

import hashlib
import re
import zlib
from dataclasses import dataclass, field
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
_FILE = re.compile(r"^(\d{3})_([a-z0-9_]+)\.sql$")
_SCHEMA = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


class MigrationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str = field(repr=False)
    checksum: str = ""

    def render(self, dim: int) -> str:
        return self.sql.replace("${EMBEDDING_DIM}", str(int(dim)))


def discover(directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    migrations = []
    for path in sorted(directory.glob("*.sql")):
        match = _FILE.match(path.name)
        if not match:
            raise MigrationError(f"migration file name is not NNN_name.sql: {path.name}")
        text = path.read_text(encoding="utf-8")
        migrations.append(
            Migration(int(match.group(1)), match.group(2), text, hashlib.sha256(text.encode()).hexdigest())
        )
    versions = [m.version for m in migrations]
    if len(set(versions)) != len(versions):
        raise MigrationError("two migration files share a version number")
    return migrations


def check_schema_name(schema: str) -> str:
    if not _SCHEMA.match(schema):
        raise MigrationError(f"DB_SCHEMA must be a lower case identifier, got {schema!r}")
    return schema


# Used unless DATABASE_URL sets them. Without them a database host that vanishes without
# closing its connections blocks a caller for as long as TCP retries (15 minutes and more).
_CONNECT_DEFAULTS = {
    "connect_timeout": "5",
    "keepalives_idle": "20",
    "keepalives_interval": "5",
    "keepalives_count": "3",
    "tcp_user_timeout": "30000",
}


def with_timeouts(conninfo: str) -> str:
    """The connection string with timeouts for a host that does not answer."""
    given = conninfo_to_dict(conninfo)
    return make_conninfo(conninfo, **{k: v for k, v in _CONNECT_DEFAULTS.items() if k not in given})


def set_search_path(conn: psycopg.Connection, schema: str) -> None:
    conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(check_schema_name(schema))))


def migrate(conninfo: str, schema: str = "public", dim: int = 384, directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    """Apply every pending migration to ``schema``; returns the ones applied now."""
    migrations = discover(directory)
    lock_key = zlib.crc32(f"graphrag-migrations:{check_schema_name(schema)}".encode())
    applied_now: list[Migration] = []
    with psycopg.connect(with_timeouts(conninfo), autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
        try:
            conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
            set_search_path(conn, schema)
            conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                " version integer PRIMARY KEY, name text NOT NULL, checksum text NOT NULL,"
                " applied_at timestamptz NOT NULL DEFAULT now())"
            )
            done = dict(conn.execute("SELECT version, checksum FROM schema_migrations").fetchall())
            for m in migrations:
                if m.version in done:
                    if done[m.version] != m.checksum:
                        raise MigrationError(
                            f"migration {m.version:03d}_{m.name} was changed after it was "
                            "applied; add a new migration instead"
                        )
                    continue
                with conn.transaction():
                    conn.execute(m.render(dim).encode())  # no parameters, so several statements are allowed
                    conn.execute(
                        "INSERT INTO schema_migrations (version, name, checksum) VALUES (%s, %s, %s)",
                        (m.version, m.name, m.checksum),
                    )
                applied_now.append(m)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
    return applied_now


def applied_versions(conninfo: str, schema: str = "public") -> list[tuple[int, str]]:
    with psycopg.connect(with_timeouts(conninfo), autocommit=True) as conn:
        set_search_path(conn, schema)
        return [(v, n) for v, n in conn.execute("SELECT version, name FROM schema_migrations ORDER BY version")]


def pending_migrations(conninfo: str, schema: str = "public") -> list[Migration]:
    """The migrations of this version that ``schema`` does not have yet."""
    try:
        done = {v for v, _ in applied_versions(conninfo, schema)}
    except psycopg.errors.UndefinedTable:
        done = set()
    return [m for m in discover() if m.version not in done]
