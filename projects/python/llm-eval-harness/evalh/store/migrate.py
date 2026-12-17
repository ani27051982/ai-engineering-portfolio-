# Author: Animesh Kumar Dubey

"""A small migration runner for the plain numbered SQL files in evalh/store/migrations.

Files are named NNN_description.sql and applied in order, each in its own transaction together with its
row in schema_migrations (version, name, checksum, applied_at). A transaction-level advisory lock makes
concurrent runners (two coordinators starting at once) wait for each other instead of racing. A file that
was changed after it was applied is reported as an error, never re-applied.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

from psycopg import sql
from psycopg_pool import ConnectionPool

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
FILE_RE = re.compile(r"^(\d{3})_([a-z0-9_]+)\.sql$")
LOCK_ID = 0x6576616C68  # "evalh": serialises migration runners across processes


class MigrationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode("utf-8")).hexdigest()


def discover(directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    found = []
    for path in sorted(directory.glob("*.sql")):
        match = FILE_RE.match(path.name)
        if not match:
            raise MigrationError(f"{path.name}: migration files must be named NNN_description.sql")
        found.append(Migration(int(match.group(1)), match.group(2), path.read_text(encoding="utf-8")))
    versions = [m.version for m in found]
    if len(set(versions)) != len(versions):
        raise MigrationError(f"duplicate migration versions in {directory}")
    return found


def _ensure_bookkeeping(pool: ConnectionPool, schema: str) -> None:
    with pool.connection() as conn, conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_ID,))
        conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
        conn.execute("""
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version    integer PRIMARY KEY,
                name       text NOT NULL,
                checksum   text NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT now()
            )""")


def applied(pool: ConnectionPool) -> dict[int, tuple[str, str]]:
    with pool.connection() as conn:
        rows = conn.execute("SELECT version, name, checksum FROM schema_migrations ORDER BY version").fetchall()
    return {v: (n, c) for v, n, c in rows}


def migrate(pool: ConnectionPool, schema: str, directory: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply pending migrations. Returns one line per migration: applied, or already applied."""
    _ensure_bookkeeping(pool, schema)
    lines = []
    for mig in discover(directory):
        with pool.connection() as conn, conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_ID,))
            row = conn.execute("SELECT checksum FROM schema_migrations WHERE version = %s",
                               (mig.version,)).fetchone()
            if row is not None:
                if row[0] != mig.checksum:
                    raise MigrationError(f"migration {mig.version:03d}_{mig.name} changed after it was applied "
                                         "(checksum mismatch); add a new migration instead")
                lines.append(f"ok       {mig.version:03d}_{mig.name}")
                continue
            conn.execute(mig.sql)
            conn.execute("INSERT INTO schema_migrations (version, name, checksum) VALUES (%s, %s, %s)",
                         (mig.version, mig.name, mig.checksum))
            lines.append(f"applied  {mig.version:03d}_{mig.name}")
    return lines


def status(pool: ConnectionPool, schema: str, directory: Path = MIGRATIONS_DIR) -> list[str]:
    _ensure_bookkeeping(pool, schema)
    done = applied(pool)
    lines = []
    for mig in discover(directory):
        if mig.version not in done:
            lines.append(f"pending  {mig.version:03d}_{mig.name}")
        elif done[mig.version][1] != mig.checksum:
            lines.append(f"CHANGED  {mig.version:03d}_{mig.name} (checksum differs from the applied file)")
        else:
            lines.append(f"applied  {mig.version:03d}_{mig.name}")
    return lines
