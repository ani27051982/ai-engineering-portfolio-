# Migration runner for the numbered SQL files in regrag/migrations (python -m regrag migrate).
#
# Author: Animesh Kumar Dubey

"""Apply ``regrag/migrations/NNN_name.sql`` files in order.

Each applied file is recorded in ``schema_migrations`` with its SHA-256; a file edited after it
was applied stops the runner (write a new migration instead). Every file runs in its own
transaction, so a failing file leaves nothing behind, and a session advisory lock stops two
processes that start at the same time (API replicas, the relay, the consumer) from applying
the same file twice.
"""

from __future__ import annotations

import hashlib
import re
import zlib
from dataclasses import dataclass
from pathlib import Path

import psycopg
from psycopg import sql

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
_FILE = re.compile(r"^(\d{3})_([a-z0-9_]+)\.sql$")
_SCHEMA = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


class MigrationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str
    checksum: str


def discover(directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    out = []
    for path in sorted(directory.glob("*.sql")):
        m = _FILE.match(path.name)
        if not m:
            raise MigrationError(f"migration file name is not NNN_name.sql: {path.name}")
        text = path.read_text(encoding="utf-8")
        out.append(Migration(int(m.group(1)), m.group(2), text, hashlib.sha256(text.encode()).hexdigest()))
    versions = [m.version for m in out]
    if len(versions) != len(set(versions)):
        raise MigrationError("two migration files share a version number")
    return out


def check_schema_name(schema: str) -> str:
    if not _SCHEMA.match(schema):
        raise MigrationError(f"DB_SCHEMA must be a lower case identifier, got {schema!r}")
    return schema


def set_search_path(conn: psycopg.Connection, schema: str) -> None:
    conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(check_schema_name(schema))))


def migrate(conninfo: str, schema: str = "public", directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    """Apply every pending migration to ``schema``; returns those applied by this call."""
    migrations = discover(directory)
    lock = zlib.crc32(f"regrag-migrations:{check_schema_name(schema)}".encode())
    applied: list[Migration] = []
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (lock,))
        try:
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
            set_search_path(conn, schema)
            conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version integer PRIMARY KEY,"
                         " name text NOT NULL, checksum text NOT NULL,"
                         " applied_at timestamptz NOT NULL DEFAULT now())")
            done = dict(conn.execute("SELECT version, checksum FROM schema_migrations").fetchall())
            for m in migrations:
                if m.version in done:
                    if done[m.version] != m.checksum:
                        raise MigrationError(f"migration {m.version:03d}_{m.name} changed after it was applied")
                    continue
                with conn.transaction():
                    conn.execute(m.sql)
                    conn.execute("INSERT INTO schema_migrations (version, name, checksum) VALUES (%s, %s, %s)",
                                 (m.version, m.name, m.checksum))
                applied.append(m)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (lock,))
    return applied


def applied_versions(conninfo: str, schema: str = "public") -> list[tuple[int, str]]:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        set_search_path(conn, schema)
        return [tuple(r) for r in conn.execute("SELECT version, name FROM schema_migrations ORDER BY version")]
