# Author: Animesh Kumar Dubey

"""Load a generated warehouse into DuckDB (offline) or PostgreSQL.

DuckDB: one file (``WAREHOUSE_PATH``) with the tables in schema ``warehouse`` and the
load metadata in schema ``meta``; queries later open it read only with external file
access disabled.

PostgreSQL: the tables go into ``WAREHOUSE_SCHEMA`` (default ``warehouse``) of the
project database in one transaction (create, COPY, keys, indexes, ANALYZE). They are built
in a schema of their own that takes the old one's place at the end, so questions are answered
from the old data during a reload. The reader login (reader.py, default ``texttosql_reader``)
gets USAGE on that schema and SELECT on its tables and nothing else; generated SQL runs in
its connections. The load is recorded in ``warehouse_loads`` (in the application schema) with
its data version, which keys the Redis result cache.
"""

from __future__ import annotations

import json
import logging
import tempfile
from pathlib import Path

from .generator import Warehouse
from .schema import TABLES, create_table_sql, foreign_key_sql, index_sql

logger = logging.getLogger(__name__)


def load_duckdb(wh: Warehouse, path: Path, schema: str = "warehouse") -> dict[str, int]:
    import duckdb

    if path.stem == schema:
        raise ValueError(f"the DuckDB file name {path.name} would clash with schema {schema!r}; rename the file")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    for stale in (tmp_path, Path(str(tmp_path) + ".wal")):
        stale.unlink(missing_ok=True)
    conn = duckdb.connect(str(tmp_path))
    try:
        conn.execute(f"CREATE SCHEMA {schema}")
        conn.execute("CREATE SCHEMA meta")
        with tempfile.TemporaryDirectory() as tmp:
            for table in TABLES:
                conn.execute(create_table_sql(table, schema))
                csv_path = Path(tmp) / f"{table.name}.csv"
                csv_path.write_text(wh.csv_text(table.name), encoding="utf-8")
                conn.execute(f"COPY {schema}.{table.name} FROM '{csv_path}' (HEADER, NULLSTR '')")
        conn.execute(
            "CREATE TABLE meta.load_info (data_version TEXT, seed INTEGER, scale DOUBLE, row_counts TEXT, "
            "loaded_at TIMESTAMP DEFAULT current_timestamp)"
        )
        conn.execute(
            "INSERT INTO meta.load_info (data_version, seed, scale, row_counts) VALUES (?, ?, ?, ?)",
            [wh.data_version, wh.seed, wh.scale, json.dumps(wh.counts())],
        )
        conn.execute("CHECKPOINT")
    finally:
        conn.close()
    tmp_path.replace(path)  # readers never see a half-written file
    return wh.counts()


def load_postgres(
    wh: Warehouse,
    conninfo: str,
    schema: str = "warehouse",
    reader_role: str = "texttosql_reader",
    app_schema: str = "public",
    reader_url: str | None = None,
) -> dict[str, int]:
    import psycopg
    from psycopg import sql

    from ..pgpool import with_timeouts
    from .reader import ensure_reader_login, grant_reader, reader_conninfo, reader_name

    ident = sql.Identifier
    reader = reader_conninfo(conninfo, reader_role, reader_url)
    ensure_reader_login(conninfo, reader)
    target, schema = schema, f"{schema[:50]}__loading"  # replaces the target schema at the end
    with psycopg.connect(with_timeouts(conninfo)) as conn, conn.transaction():
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(ident(schema)))
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(ident(schema)))
        for table in TABLES:
            conn.execute(create_table_sql(table, schema).encode())
            columns = sql.SQL(", ").join(ident(c) for c in table.column_names)
            copy = sql.SQL("COPY {}.{} ({}) FROM STDIN").format(ident(schema), ident(table.name), columns)
            with conn.cursor().copy(copy) as cp:
                for row in wh.rows[table.name]:
                    cp.write_row(row)
        for table in TABLES:
            for stmt in foreign_key_sql(table, schema) + index_sql(table, schema):
                conn.execute(stmt.encode())
        for table in TABLES:
            conn.execute(sql.SQL("ANALYZE {}.{}").format(ident(schema), ident(table.name)))
        grant_reader(conn, schema, reader_name(reader))
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(ident(target)))
        conn.execute(sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(ident(schema), ident(target)))
        conn.execute(
            sql.SQL(
                "INSERT INTO {}.warehouse_loads (data_version, warehouse_schema, seed, scale, row_counts) "
                "VALUES (%s, %s, %s, %s, %s)"
            ).format(ident(app_schema)),
            (wh.data_version, target, wh.seed, wh.scale, json.dumps(wh.counts())),
        )
    return wh.counts()
