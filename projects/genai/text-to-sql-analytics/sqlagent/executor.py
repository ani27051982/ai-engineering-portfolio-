# Author: Animesh Kumar Dubey

"""Warehouse executors: DuckDB (offline file) and PostgreSQL.

Both enforce, independently of the SQL guard:

* **read only**: PostgreSQL runs every query in ``BEGIN READ ONLY`` under ``SET LOCAL ROLE``
  to a NOLOGIN role that can only SELECT from the warehouse schema (or, with
  ``WAREHOUSE_DATABASE_URL``, as a separate read-only login); DuckDB opens the file with
  ``read_only=True``, external file access disabled and the configuration locked;
* **statement timeout**: ``SET LOCAL statement_timeout`` in PostgreSQL, an interrupt
  timer in DuckDB;
* **cost check**: ``explain()`` returns the planner's estimate before execution (total
  cost in PostgreSQL, the sum of estimated operator cardinalities in DuckDB), and the
  agent refuses plans above ``MAX_PLAN_COST`` / ``MAX_PLAN_ROWS``;
* **row cap**: at most ``max_rows`` rows are returned, with a truncated flag.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import threading
import time
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

logger = logging.getLogger(__name__)

LOW_CARDINALITY_COLUMNS = (
    ("products", "category"),
    ("products", "subcategory"),
    ("products", "brand"),
    ("stores", "store_region"),
    ("stores", "store_name"),
    ("stores", "format"),
    ("stores", "city"),
    ("orders", "channel"),
    ("orders", "payment_method"),
    ("orders", "status"),
    ("customers", "region"),
    ("customers", "segment"),
    ("customers", "loyalty_tier"),
    ("promotions", "promotion_name"),
    ("promotions", "promo_type"),
    ("returns", "reason"),
)


class ExecutionError(RuntimeError):
    """The warehouse rejected or aborted the query. ``kind`` is error, timeout,
    permission or read_only; the message is fed back to the generator for a repair."""

    def __init__(self, message: str, kind: str = "error") -> None:
        super().__init__(message)
        self.kind = kind


def json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dt.datetime):
        return value.date().isoformat() if value.time() == dt.time() else value.isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, dt.timedelta):
        return value.total_seconds()
    if isinstance(value, bytes | bytearray | memoryview):
        return bytes(value).hex()
    return value


@dataclass
class QueryResult:
    columns: list[str]
    rows: list[list[Any]]
    truncated: bool = False
    elapsed_ms: float = 0.0
    backend: str = ""
    plan_cost: float | None = None

    @property
    def row_count(self) -> int:
        return len(self.rows)

    def to_dict(self) -> dict[str, Any]:
        return {
            "columns": self.columns,
            "rows": self.rows,
            "row_count": self.row_count,
            "truncated": self.truncated,
            "elapsed_ms": round(self.elapsed_ms, 2),
            "backend": self.backend,
            "plan_cost": self.plan_cost,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> QueryResult:
        return cls(
            list(data["columns"]),
            [list(r) for r in data["rows"]],
            bool(data.get("truncated", False)),
            float(data.get("elapsed_ms", 0.0)),
            str(data.get("backend", "")),
            data.get("plan_cost"),
        )


@dataclass
class WarehouseInfo:
    backend: str
    data_version: str
    row_counts: dict[str, int] = field(default_factory=dict)
    loaded_at: str | None = None


class Executor(Protocol):
    backend: str
    cost_unit: str

    def explain(self, sql: str) -> float: ...
    def execute(self, sql: str, max_rows: int) -> QueryResult: ...
    def info(self) -> WarehouseInfo: ...
    def distinct_values(self, limit: int = 60) -> dict[tuple[str, str], list[str]]: ...
    def ping(self) -> bool: ...
    def close(self) -> None: ...


def _rows(fetched: list[tuple], max_rows: int) -> tuple[list[list[Any]], bool]:
    truncated = len(fetched) > max_rows
    return [[json_value(v) for v in row] for row in fetched[:max_rows]], truncated


# ----------------------------------------------------------------------------- DuckDB


class DuckDBExecutor:
    backend = "duckdb"
    cost_unit = "estimated rows"

    def __init__(self, path: Path, *, schema: str = "warehouse", timeout_ms: int = 5000, threads: int = 2) -> None:
        import duckdb

        if not Path(path).exists():
            raise FileNotFoundError(f"no warehouse at {path}: run `python -m sqlagent load-warehouse` first")
        self.path = Path(path)
        self.schema = schema
        self.timeout_ms = timeout_ms
        self._conn = duckdb.connect(
            str(path), read_only=True, config={"enable_external_access": False, "threads": threads}
        )
        try:
            self._conn.execute("SET lock_configuration = true")
        except duckdb.InvalidInputException as exc:  # a second executor on the same file in this process
            if "locked" not in str(exc):
                raise
        self._duckdb = duckdb

    def _cursor(self):
        return self._conn.cursor()

    def explain(self, sql: str) -> float:
        cur = self._cursor()
        try:
            rows = cur.execute(f"EXPLAIN (FORMAT JSON) {sql}").fetchall()
        except self._duckdb.Error as exc:
            raise ExecutionError(_first_line(exc)) from exc
        finally:
            cur.close()
        total = 0.0
        for _, plan in rows:
            total += _duckdb_cardinality(json.loads(plan))
        return total

    def execute(self, sql: str, max_rows: int) -> QueryResult:
        cur = self._cursor()
        timer = threading.Timer(self.timeout_ms / 1000, cur.interrupt)
        started = time.perf_counter()
        timer.start()
        try:
            cur.execute(sql)
            columns = [d[0] for d in cur.description or []]
            fetched = cur.fetchmany(max_rows + 1)
        except self._duckdb.InterruptException as exc:
            raise ExecutionError(
                f"canceling statement due to statement timeout ({self.timeout_ms} ms)", "timeout"
            ) from exc
        except self._duckdb.Error as exc:
            kind = "read_only" if "read-only" in str(exc).lower() or "read only" in str(exc).lower() else "error"
            raise ExecutionError(_first_line(exc), kind) from exc
        finally:
            timer.cancel()
            cur.close()
        rows, truncated = _rows(fetched, max_rows)
        return QueryResult(columns, rows, truncated, (time.perf_counter() - started) * 1000, self.backend)

    def info(self) -> WarehouseInfo:
        cur = self._cursor()
        try:
            row = cur.execute(
                "SELECT data_version, row_counts, CAST(loaded_at AS VARCHAR) FROM meta.load_info "
                "ORDER BY loaded_at DESC LIMIT 1"
            ).fetchone()
        finally:
            cur.close()
        if row is None:
            return WarehouseInfo(self.backend, "unknown")
        return WarehouseInfo(self.backend, row[0], json.loads(row[1]), row[2])

    def distinct_values(self, limit: int = 60) -> dict[tuple[str, str], list[str]]:
        out: dict[tuple[str, str], list[str]] = {}
        cur = self._cursor()
        try:
            for table, column in LOW_CARDINALITY_COLUMNS:
                rows = cur.execute(
                    f'SELECT DISTINCT "{column}" FROM {self.schema}."{table}" ORDER BY 1 LIMIT {int(limit)}'
                ).fetchall()
                out[(table, column)] = [str(r[0]) for r in rows if r[0] is not None]
        finally:
            cur.close()
        return out

    def ping(self) -> bool:
        try:
            cur = self._cursor()
            cur.execute("SELECT 1").fetchone()
            cur.close()
            return True
        except Exception:
            return False

    def close(self) -> None:
        self._conn.close()


def _duckdb_cardinality(node: Any) -> float:
    if isinstance(node, list):
        return sum(_duckdb_cardinality(n) for n in node)
    if not isinstance(node, dict):
        return 0.0
    total = 0.0
    extra = node.get("extra_info") or {}
    if isinstance(extra, dict):
        try:
            total += float(extra.get("Estimated Cardinality", 0) or 0)
        except (TypeError, ValueError):
            pass
    return total + sum(_duckdb_cardinality(c) for c in node.get("children", []))


# ----------------------------------------------------------------------------- PostgreSQL


class PostgresExecutor:
    """``conninfo`` is the application's DATABASE_URL; queries switch to ``reader_role``
    with SET LOCAL ROLE. With ``reader_conninfo`` (WAREHOUSE_DATABASE_URL, a login that
    can only read the warehouse) queries use that connection instead and no role switch
    is needed. Metadata (data version, distinct values) is read with ``conninfo``."""

    backend = "postgres"
    cost_unit = "planner cost"

    def __init__(
        self,
        conninfo: str | None,
        *,
        schema: str = "warehouse",
        app_schema: str = "public",
        reader_role: str | None = "texttosql_reader",
        reader_conninfo: str | None = None,
        timeout_ms: int = 5000,
        pool_size: int = 4,
    ) -> None:
        from .pgpool import Pool

        if not conninfo and not reader_conninfo:
            raise ValueError("PostgresExecutor needs DATABASE_URL or WAREHOUSE_DATABASE_URL")
        self.schema = schema
        self.app_schema = app_schema
        self.reader_role = None if reader_conninfo else reader_role
        self.timeout_ms = timeout_ms
        self._query_pool = Pool(reader_conninfo or conninfo or "", pool_size)
        self._meta_pool = Pool(conninfo, 2) if conninfo else None

    def _begin(self, conn) -> None:
        from psycopg import sql

        conn.execute("SET TRANSACTION READ ONLY")
        if self.reader_role:
            conn.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(self.reader_role)))
        conn.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal(f"{int(self.timeout_ms)}ms")))
        conn.execute("SET LOCAL lock_timeout = '1s'")
        conn.execute("SET LOCAL idle_in_transaction_session_timeout = '30s'")
        conn.execute(sql.SQL("SET LOCAL search_path TO {}").format(sql.Identifier(self.schema)))

    def _run(self, sql_text: str, max_rows: int | None):
        import psycopg

        with self._query_pool.connection() as conn:
            try:
                with conn.transaction(force_rollback=True):
                    self._begin(conn)
                    cur = conn.execute(sql_text.encode())
                    columns = [d.name for d in cur.description or []]
                    fetched = cur.fetchmany(max_rows + 1) if max_rows is not None else cur.fetchall()
                    return columns, fetched
            except psycopg.errors.QueryCanceled as exc:
                raise ExecutionError(_first_line(exc), "timeout") from exc
            except psycopg.errors.InsufficientPrivilege as exc:
                raise ExecutionError(_first_line(exc), "permission") from exc
            except psycopg.errors.ReadOnlySqlTransaction as exc:
                raise ExecutionError(_first_line(exc), "read_only") from exc
            except psycopg.Error as exc:
                raise ExecutionError(_first_line(exc)) from exc

    def explain(self, sql: str) -> float:
        _, rows = self._run(f"EXPLAIN (FORMAT JSON) {sql}", None)
        plan = rows[0][0]
        if isinstance(plan, str):
            plan = json.loads(plan)
        return float(plan[0]["Plan"]["Total Cost"])

    def execute(self, sql: str, max_rows: int) -> QueryResult:
        started = time.perf_counter()
        columns, fetched = self._run(sql, max_rows)
        rows, truncated = _rows(fetched, max_rows)
        return QueryResult(columns, rows, truncated, (time.perf_counter() - started) * 1000, self.backend)

    def info(self) -> WarehouseInfo:
        from psycopg import sql

        if self._meta_pool is None:
            return WarehouseInfo(self.backend, "unknown")
        with self._meta_pool.connection() as conn:
            row = conn.execute(
                sql.SQL(
                    "SELECT data_version, row_counts, loaded_at::text FROM {}.warehouse_loads "
                    "WHERE warehouse_schema = %s ORDER BY load_id DESC LIMIT 1"
                ).format(sql.Identifier(self.app_schema)),
                (self.schema,),
            ).fetchone()
        if row is None:
            return WarehouseInfo(self.backend, "unknown")
        counts = row[1] if isinstance(row[1], dict) else json.loads(row[1])
        return WarehouseInfo(self.backend, row[0], counts, row[2])

    def distinct_values(self, limit: int = 60) -> dict[tuple[str, str], list[str]]:
        from psycopg import sql

        out: dict[tuple[str, str], list[str]] = {}
        pool = self._meta_pool or self._query_pool
        with pool.connection() as conn:
            for table, column in LOW_CARDINALITY_COLUMNS:
                rows = conn.execute(
                    sql.SQL("SELECT DISTINCT {c} FROM {s}.{t} ORDER BY 1 LIMIT {n}").format(
                        c=sql.Identifier(column),
                        s=sql.Identifier(self.schema),
                        t=sql.Identifier(table),
                        n=sql.Literal(int(limit)),
                    )
                ).fetchall()
                out[(table, column)] = [str(r[0]) for r in rows if r[0] is not None]
        return out

    def ping(self) -> bool:
        try:
            with self._query_pool.connection(timeout=2) as conn:
                conn.execute("SELECT 1").fetchone()
            return True
        except Exception:
            return False

    def close(self) -> None:
        self._query_pool.close()
        if self._meta_pool is not None:
            self._meta_pool.close()


def _first_line(exc: BaseException) -> str:
    text = str(exc).strip()
    return (text.splitlines()[0] if text else type(exc).__name__)[:500]
