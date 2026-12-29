# Author: Animesh Kumar Dubey

"""A small migration runner for plain numbered SQL files (docqa/migrations/NNN_name.sql).

Applied versions are recorded in ``schema_migrations`` with the file's SHA-256, so an
edited migration is reported instead of silently diverging. Each file runs in its own
transaction (Postgres DDL is transactional, so a failing file leaves nothing behind),
and a session advisory lock keeps two processes that start together (the API and the
worker) from applying the same file twice.

    python -m docqa migrate          # uses DATABASE_URL and DB_SCHEMA
"""

from __future__ import annotations

import hashlib
import re
import zlib
from dataclasses import dataclass
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
_FILE = re.compile(r"^(\d{3})_([a-z0-9_]+)\.sql$")
_SCHEMA = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


# Used when DATABASE_URL names none, so that a database host that vanishes without closing its
# connections costs seconds, not the operating system's hours.
_TIMEOUTS = {"connect_timeout": 5, "keepalives_idle": 30, "keepalives_interval": 10,
             "keepalives_count": 3, "tcp_user_timeout": 30_000}


def connection_timeouts(conninfo: str) -> dict[str, int]:
    given = conninfo_to_dict(conninfo)
    return {name: value for name, value in _TIMEOUTS.items() if name not in given}


class MigrationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str
    checksum: str


def discover(directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    migrations = []
    for path in sorted(directory.glob("*.sql")):
        match = _FILE.match(path.name)
        if not match:
            raise MigrationError(f"migration file name not NNN_name.sql: {path.name}")
        text = path.read_text(encoding="utf-8")
        migrations.append(Migration(int(match.group(1)), match.group(2), text,
                                    hashlib.sha256(text.encode()).hexdigest()))
    versions = [m.version for m in migrations]
    if len(set(versions)) != len(versions):
        raise MigrationError("two migration files share a version number")
    return migrations


def check_schema_name(schema: str) -> str:
    if not _SCHEMA.match(schema):
        raise MigrationError(f"DB_SCHEMA must be a lower case identifier, got {schema!r}")
    return schema


def set_search_path(conn: psycopg.Connection, schema: str) -> None:
    conn.execute(sql.SQL("SET search_path TO {}, public").format(
        sql.Identifier(check_schema_name(schema))))


def migrate(conninfo: str, schema: str = "public",
            directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    """Apply every pending migration to ``schema``; returns the ones applied now."""
    migrations = discover(directory)
    lock_key = zlib.crc32(f"docqa-migrations:{check_schema_name(schema)}".encode())
    applied_now: list[Migration] = []
    with psycopg.connect(conninfo, autocommit=True, **connection_timeouts(conninfo)) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
        try:
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
            set_search_path(conn, schema)
            conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                " version integer PRIMARY KEY, name text NOT NULL, checksum text NOT NULL,"
                " applied_at timestamptz NOT NULL DEFAULT now())")
            done = {v: c for v, c in conn.execute(
                "SELECT version, checksum FROM schema_migrations").fetchall()}
            for m in migrations:
                if m.version in done:
                    if done[m.version] != m.checksum:
                        raise MigrationError(
                            f"migration {m.version:03d}_{m.name} was changed after it was "
                            "applied; add a new migration instead")
                    continue
                with conn.transaction():
                    conn.execute(m.sql)  # no parameters, so several statements are allowed
                    conn.execute("INSERT INTO schema_migrations (version, name, checksum) "
                                 "VALUES (%s, %s, %s)", (m.version, m.name, m.checksum))
                applied_now.append(m)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
    return applied_now


def applied_versions(conninfo: str, schema: str = "public") -> list[tuple[int, str]]:
    with psycopg.connect(conninfo, autocommit=True, **connection_timeouts(conninfo)) as conn:
        set_search_path(conn, schema)
        return [(v, n) for v, n in conn.execute(
            "SELECT version, name FROM schema_migrations ORDER BY version").fetchall()]
