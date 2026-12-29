# Author: Animesh Kumar Dubey

"""Warehouse executors: DuckDB (offline file) and PostgreSQL.

Both enforce, independently of the SQL guard:

* **read only**: PostgreSQL runs every query in a ``READ ONLY`` transaction on a connection
  opened by the reader login, which can only SELECT from the warehouse schema
  (warehouse/reader.py), as a single statement of the extended protocol; DuckDB opens the
  file with ``read_only=True``, external file access disabled and the configuration locked;
* **statement timeout**: ``SET LOCAL statement_timeout`` in PostgreSQL, an interrupt
  timer in DuckDB;
* **cost check**: ``explain()`` returns the planner's estimate before execution (total
  cost in PostgreSQL, the sum of estimated operator cardinalities in DuckDB), and the
  agent refuses plans above ``MAX_PLAN_COST`` / ``MAX_PLAN_ROWS``;
* **result cap**: at most ``max_rows`` rows are returned, with a truncated flag. Rows are read
  one by one, and a result above ``MAX_RESULT_BYTES`` ends the query instead of filling the
  memory of the API: one numeric can be 131,000 digits long.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import math
import sys
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import closing
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

logger = logging.getLogger(__name__)

MAX_RESULT_BYTES = 16 * 1024 * 1024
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
    """The warehouse rejected or aborted the query. ``kind`` is error, timeout, permission,
    read_only or unavailable (the database could not be reached: nothing a repair can fix);
    the message of an error or timeout is fed back to the generator."""

    def __init__(self, message: str, kind: str = "error") -> None:
        super().__init__(message)
        self.kind = kind


def json_value(value: Any) -> Any:
    if isinstance(value, Decimal | float):  # JSON has no NaN and no infinity
        return float(value) if math.isfinite(value) and abs(value) <= sys.float_info.max else None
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


def _rows(fetched: Iterable[tuple], max_rows: int) -> tuple[list[list[Any]], bool]:
    rows, size = [], 0
    for row in fetched:
        if len(rows) == max_rows:
            return rows, True
        size += sum(len(v) if isinstance(v, str | bytes) else sys.getsizeof(v) for v in row)
        if size > MAX_RESULT_BYTES:
            raise ExecutionError(
                f"the result is larger than {MAX_RESULT_BYTES // 2**20} MB; select fewer or shorter columns"
            )
        rows.append([json_value(v) for v in row])
    return rows, False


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
            rows, truncated = _rows(_in_batches(cur), max_rows)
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


def _in_batches(cur, size: int = 50) -> Iterator[tuple]:
    while batch := cur.fetchmany(size):
        yield from batch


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
    """``conninfo`` is the application's DATABASE_URL and reads only metadata (data version,
    distinct values). Queries run in connections of the reader login: ``reader_conninfo``
    (WAREHOUSE_DATABASE_URL), or ``reader_role`` with the password derived from DATABASE_URL."""

    backend = "postgres"
    cost_unit = "planner cost"

    def __init__(
        self,
        conninfo: str | None,
        *,
        schema: str = "warehouse",
        app_schema: str = "public",
        reader_role: str = "texttosql_reader",
        reader_conninfo: str | None = None,
        timeout_ms: int = 5000,
        pool_size: int = 4,
    ) -> None:
        from .pgpool import Pool
        from .warehouse.reader import check_reader
        from .warehouse.reader import reader_conninfo as reader_url

        if not conninfo and not reader_conninfo:
            raise ValueError("PostgresExecutor needs DATABASE_URL or WAREHOUSE_DATABASE_URL")
        self.schema = schema
        self.app_schema = app_schema
        self.timeout_ms = timeout_ms
        self._query_pool = Pool(
            reader_url(conninfo, reader_role, reader_conninfo),
            pool_size,
            lambda conn: check_reader(conn, schema, app_schema),
        )
        self._meta_pool = Pool(conninfo, 2, _limit_statements) if conninfo else None

    def check_login(self) -> None:
        """Raise ReaderError unless the reader login works and can do nothing but read the warehouse."""
        import psycopg

        from .warehouse.reader import ReaderError, admin_statement

        try:
            with self._query_pool.connection():
                pass
        except psycopg.OperationalError as exc:
            raise ReaderError(
                f"the reader login cannot connect: {_first_line(exc)}. Run `python -m sqlagent migrate`, or as an "
                f"administrator: {admin_statement(self._query_pool.conninfo)}"
            ) from exc

    def _begin(self, conn) -> None:
        from psycopg import sql

        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal(f"{int(self.timeout_ms)}ms")))
        conn.execute("SET LOCAL lock_timeout = '1s'")
        conn.execute("SET LOCAL idle_in_transaction_session_timeout = '30s'")
        conn.execute(sql.SQL("SET LOCAL search_path TO {}").format(sql.Identifier(self.schema)))

    def _run(self, sql_text: str, read: Callable[[Iterator[tuple]], Any]) -> tuple[list[str], Any]:
        """The columns, and what ``read`` makes of the rows while they arrive."""
        import psycopg

        from .pgpool import PoolTimeout, is_outage

        try:
            with self._query_pool.connection() as conn, conn.transaction(force_rollback=True):
                self._begin(conn)
                # stream() uses the extended protocol, which takes one statement, so nothing can
                # end this transaction and carry on outside it ("COMMIT; ..."). Closing it early
                # cancels the query.
                cur = conn.cursor()
                with closing(cur.stream(sql_text.encode())) as rows:
                    result = read(rows)
                if cur.description is None:  # no row came, and a stream names its columns with the first
                    conn.pgconn.prepare(b"", sql_text.encode())
                    about = conn.pgconn.describe_prepared(b"")
                    return [(about.fname(i) or b"").decode() for i in range(about.nfields)], result
                return [d.name for d in cur.description], result
        except psycopg.errors.QueryCanceled as exc:
            raise ExecutionError(_first_line(exc), "timeout") from exc
        except psycopg.errors.InsufficientPrivilege as exc:
            raise ExecutionError(_first_line(exc), "permission") from exc
        except psycopg.errors.ReadOnlySqlTransaction as exc:
            raise ExecutionError(_first_line(exc), "read_only") from exc
        except (psycopg.OperationalError, psycopg.InterfaceError, PoolTimeout) as exc:
            # out of memory or over a configured limit: this query did it, the database is there
            its_own_fault = getattr(exc, "sqlstate", None) in ("53200", "53400")
            if its_own_fault or not is_outage(exc):
                raise ExecutionError(_first_line(exc)) from exc
            logger.warning("the warehouse is not available: %s", _first_line(exc))
            raise ExecutionError("the warehouse is not available", "unavailable") from exc
        except psycopg.Error as exc:
            raise ExecutionError(_first_line(exc)) from exc

    def explain(self, sql: str) -> float:
        _, rows = self._run(f"EXPLAIN (FORMAT JSON) {sql}", list)
        plan = rows[0][0]
        if isinstance(plan, str):
            plan = json.loads(plan)
        return float(plan[0]["Plan"]["Total Cost"])

    def execute(self, sql: str, max_rows: int) -> QueryResult:
        started = time.perf_counter()
        columns, (rows, truncated) = self._run(sql, lambda fetched: _rows(fetched, max_rows))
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


def _limit_statements(conn) -> None:
    conn.execute("SET statement_timeout = '30s'")


def _first_line(exc: BaseException) -> str:
    text = str(exc).strip()
    return (text.splitlines()[0] if text else type(exc).__name__)[:500]
