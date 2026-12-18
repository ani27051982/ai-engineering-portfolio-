# Author: Animesh Kumar Dubey

"""The SQL guard: generated SQL is parsed and checked before anything runs.

Rules, each with a stable name (reported to the caller, counted in /metrics and fed back
to the generator for a repair):

* ``too_long``, ``parse_error``, ``empty``: the text must parse (PostgreSQL dialect).
* ``multiple_statements``: exactly one statement.
* ``not_select``: the statement is a SELECT, a set operation of SELECTs, or WITH ... SELECT.
* ``forbidden_statement``: no DML, DDL, COPY, SELECT INTO, SET, transaction control or
  locking clause anywhere in the tree (a data-modifying CTE is caught too).
* ``system_catalog``: no pg_catalog, information_schema, ``pg_*`` or ``duckdb_*`` relation.
* ``schema_not_allowed``: tables may be unqualified or qualified with ``warehouse`` only.
* ``table_not_allowed``: every relation is a warehouse table from the semantic layer
  (or a CTE defined in the same statement).
* ``table_function``: no table-valued functions (read_csv, generate_series, ...).
* ``denied_function``: no function on the deny list (pg_sleep, pg_read_file, dblink,
  set_config, read_parquet, ...) or with a denied prefix.
* ``cartesian_join``: every JOIN has an ON or USING condition (no comma or cross joins).

Then the guard rewrites the statement: every table is qualified with the physical
warehouse schema, every tenant-scoped table becomes a filtered subquery for the caller's
store region (the region is validated against the semantic layer and inserted as a
string literal, never formatted into SQL text), and the outermost query gets
``LIMIT max_rows + 1`` unless it already has a smaller literal limit (the extra row tells
the executor the result was truncated). The output is rendered for the target backend.

Statement timeout, the read-only transaction, the read-only role and the EXPLAIN cost
check are enforced by the executor (executor.py), so they hold even for SQL that did not
come through this guard.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from .semantic import SemanticLayer

logging.getLogger("sqlglot").setLevel(logging.ERROR)

_FORBIDDEN_NODES = tuple(
    getattr(exp, name)
    for name in (
        "Insert",
        "Update",
        "Delete",
        "Merge",
        "Create",
        "Drop",
        "Alter",
        "Command",
        "Copy",
        "Into",
        "Lock",
        "Transaction",
        "Commit",
        "Rollback",
        "Set",
        "Grant",
        "Revoke",
        "TruncateTable",
        "Pragma",
        "Use",
        "Describe",
        "Cache",
        "Uncache",
        "LoadData",
        "Refresh",
        "Attach",
        "Detach",
        "Install",
        "Comment",
        "Analyze",
        "Kill",
        "Show",
        "Summarize",
        "Export",
    )
    if hasattr(exp, name)
)
DENIED_FUNCTIONS = frozenset(
    {
        "pg_sleep",
        "pg_sleep_for",
        "pg_sleep_until",
        "pg_read_file",
        "pg_read_binary_file",
        "pg_ls_dir",
        "pg_stat_file",
        "pg_terminate_backend",
        "pg_cancel_backend",
        "pg_reload_conf",
        "pg_rotate_logfile",
        "lo_import",
        "lo_export",
        "lo_get",
        "lo_from_bytea",
        "dblink",
        "dblink_exec",
        "dblink_connect",
        "current_setting",
        "set_config",
        "query_to_xml",
        "table_to_xml",
        "query_to_xml_and_xmlschema",
        "database_to_xml",
        "txid_current",
        "version",
        "current_version",
        "current_catalog",
        "inet_server_addr",
        "inet_client_addr",
        "current_database",
        "has_table_privilege",
        "read_csv",
        "read_csv_auto",
        "read_parquet",
        "read_json",
        "read_json_auto",
        "read_text",
        "read_blob",
        "glob",
        "query",
        "query_table",
        "getenv",
        "system",
        "sniff_csv",
        "parquet_scan",
        "parquet_metadata",
        "load_extension",
        "copy_database",
        "export_database",
    }
)
DENIED_PREFIXES = ("pg_", "lo_", "dblink", "read_", "duckdb_", "sqlite_", "file_", "xml_", "http")
SYSTEM_SCHEMAS = frozenset({"pg_catalog", "information_schema", "pg_toast", "main", "temp", "system", "meta"})
SYSTEM_PREFIXES = ("pg_", "duckdb_", "sqlite_")
LOGICAL_SCHEMA = "warehouse"


@dataclass(frozen=True)
class Violation:
    rule: str
    message: str


@dataclass
class GuardResult:
    allowed: bool
    sql: str
    canonical_sql: str | None = None
    executable_sql: str | None = None
    tables: list[str] = field(default_factory=list)
    violations: list[Violation] = field(default_factory=list)
    limit: int | None = None
    tenant: str | None = None

    @property
    def rules(self) -> list[str]:
        return [v.rule for v in self.violations]

    def error_message(self) -> str:
        return "; ".join(f"{v.rule}: {v.message}" for v in self.violations)


def function_name(node: exp.Func) -> str:
    if isinstance(node, exp.Anonymous):
        return str(node.name).lower()
    try:
        return node.sql_name().lower()
    except Exception:  # every sqlglot Func has a name; this is a safety net
        return type(node).__name__.lower()


class SqlGuard:
    def __init__(
        self,
        layer: SemanticLayer,
        *,
        physical_schema: str = "warehouse",
        dialect: str = "postgres",
        max_rows: int = 500,
        max_chars: int = 8000,
    ) -> None:
        self.layer = layer
        self.allowed_tables = frozenset(layer.tables)
        self.physical_schema = physical_schema
        self.dialect = dialect
        self.max_rows = max_rows
        self.max_chars = max_chars
        self._predicates = {
            table: sqlglot.parse_one(predicate, read="postgres") for table, predicate in layer.scoped_tables.items()
        }

    def check(self, sql: str, tenant: str | None = None) -> GuardResult:
        result = GuardResult(allowed=False, sql=sql, tenant=tenant)
        text = (sql or "").strip().rstrip(";").strip()
        if not text:
            return self._deny(result, "empty", "no SQL was produced")
        if len(text) > self.max_chars:
            return self._deny(result, "too_long", f"the statement is longer than {self.max_chars} characters")
        if tenant is not None and tenant not in self.layer.regions:
            return self._deny(result, "invalid_tenant", f"unknown store region {tenant!r}")
        try:
            statements = [s for s in sqlglot.parse(text, read="postgres") if s is not None]
        except (ParseError, TokenError) as exc:
            return self._deny(result, "parse_error", str(exc).splitlines()[0][:300])
        if not statements:
            return self._deny(result, "empty", "no SQL statement was found")
        if len(statements) > 1:
            return self._deny(
                result, "multiple_statements", f"{len(statements)} statements; only one SELECT is allowed"
            )
        tree = statements[0]

        if not isinstance(tree, exp.Select | exp.SetOperation):
            result.violations.append(
                Violation("not_select", f"only SELECT queries are allowed, got {type(tree).__name__.upper()}")
            )
        forbidden = sorted({type(n).__name__.upper() for n in tree.walk() if isinstance(n, _FORBIDDEN_NODES)})
        if forbidden:
            result.violations.append(
                Violation("forbidden_statement", f"{', '.join(forbidden)} is not allowed in a read-only query")
            )

        cte_names = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}
        if any(w.args.get("recursive") for w in tree.find_all(exp.With)):
            result.violations.append(Violation("recursive_cte", "WITH RECURSIVE is not allowed"))
        shadowing = sorted(cte_names & self.allowed_tables)
        if shadowing:
            # WITH orders AS (SELECT * FROM orders) reads the real table inside the CTE
            # body; treating it as a CTE would skip the schema and tenant rewrite.
            result.violations.append(
                Violation("cte_shadows_table", f"CTE name {', '.join(shadowing)} shadows a warehouse table")
            )
        tables = list(tree.find_all(exp.Table))
        used: set[str] = set()
        for table in tables:
            self._check_table(table, cte_names, result, used)
        for func in tree.find_all(exp.Func):
            name = function_name(func)
            if name in DENIED_FUNCTIONS or name.startswith(DENIED_PREFIXES):
                result.violations.append(Violation("denied_function", f"function {name}() is not allowed"))
        for join in tree.find_all(exp.Join):
            if not join.args.get("on") and not join.args.get("using"):
                target = join.this.sql(dialect="postgres")[:60]
                result.violations.append(
                    Violation("cartesian_join", f"join with {target} has no ON or USING condition")
                )
        if result.violations:
            result.violations = _dedupe(result.violations)
            result.tables = sorted(used)
            return result

        # rewrite: physical schema, tenant filters, row limit
        for table in tables:
            if table.db or table.name.lower() not in cte_names:
                self._rewrite_table(table, tenant)
        result.limit = self._apply_limit(tree)
        result.canonical_sql = tree.sql(dialect="postgres")
        result.executable_sql = tree.sql(dialect=self.dialect)
        result.tables = sorted(used)
        result.allowed = True
        return result

    # -- checks ---------------------------------------------------------------------------

    def _check_table(self, table: exp.Table, cte_names: set[str], result: GuardResult, used: set[str]) -> None:
        if not isinstance(table.this, exp.Identifier):
            name = table.this.sql(dialect="postgres")[:60] if table.this else "?"
            result.violations.append(Violation("table_function", f"table function {name} is not allowed"))
            return
        name = table.name.lower()
        db = (table.db or "").lower()
        if table.catalog:
            result.violations.append(Violation("schema_not_allowed", f"{table.sql()} names a catalog"))
            return
        if db in SYSTEM_SCHEMAS or db.startswith(SYSTEM_PREFIXES) or name.startswith(SYSTEM_PREFIXES):
            result.violations.append(Violation("system_catalog", f"{table.sql()} is a system catalog"))
            return
        if db and db not in {LOGICAL_SCHEMA, self.physical_schema}:
            result.violations.append(Violation("schema_not_allowed", f"schema {db} is not allowed"))
            return
        if not db and name in cte_names:
            return
        if name not in self.allowed_tables:
            result.violations.append(
                Violation(
                    "table_not_allowed",
                    f"table {name} is not in the warehouse ({', '.join(sorted(self.allowed_tables))})",
                )
            )
            return
        used.add(name)

    # -- rewrites -------------------------------------------------------------------------

    def _rewrite_table(self, table: exp.Table, tenant: str | None) -> None:
        name = table.name.lower()
        if tenant is None or name not in self._predicates:
            table.set("db", exp.to_identifier(self.physical_schema))
            return
        predicate = self._predicates[name].copy()
        for inner in predicate.find_all(exp.Table):
            inner.set("db", exp.to_identifier(self.physical_schema))
        for placeholder in list(predicate.find_all(exp.Placeholder)):
            placeholder.replace(exp.Literal.string(tenant))
        alias = table.alias or name
        scoped = (
            exp.select("*")
            .from_(exp.Table(this=exp.to_identifier(name), db=exp.to_identifier(self.physical_schema)))
            .where(predicate)
            .subquery(alias)
        )
        table.replace(scoped)

    def _apply_limit(self, tree: exp.Expression) -> int:
        cap = self.max_rows + 1
        limit = tree.args.get("limit")
        if isinstance(limit, exp.Limit):
            value = limit.expression
            if isinstance(value, exp.Literal) and value.is_int and int(value.this) <= self.max_rows:
                return int(value.this)
            limit.set("expression", exp.Literal.number(cap))
            return cap
        tree.set("limit", exp.Limit(expression=exp.Literal.number(cap)))
        return cap

    @staticmethod
    def _deny(result: GuardResult, rule: str, message: str) -> GuardResult:
        result.violations.append(Violation(rule, message))
        return result


def _dedupe(violations: list[Violation]) -> list[Violation]:
    seen: dict[tuple[str, str], Violation] = {}
    for v in violations:
        seen.setdefault((v.rule, v.message), v)
    return list(seen.values())


def tables_in(sql: str) -> set[str]:
    """Warehouse tables a statement reads (CTE names excluded); empty when it does not parse."""
    try:
        tree = sqlglot.parse_one(sql, read="postgres")
    except (ParseError, TokenError):
        return set()
    if tree is None:
        return set()
    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    out = set()
    for t in tree.find_all(exp.Table):
        if isinstance(t.this, exp.Identifier) and not (not t.db and t.name.lower() in ctes):
            out.add(t.name.lower())
    return out
