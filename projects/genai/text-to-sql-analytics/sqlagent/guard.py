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
* ``denied_function``: only the functions in ``ALLOWED_FUNCTIONS`` may be called. The list is
  what business questions need (aggregates, windows, dates, rounding, text); any other name is
  refused, known or not, because a server has functions that run SQL from a string
  (``ts_stat``, ``query_to_xml``) or change the session (``set_config``).
* ``syntax_not_allowed``: the same for everything a statement is made of: only the listed
  clauses, operators, literals and cast types, and only plain words and numbers wherever the
  text of a name is printed without quotes (``AS $$...$$`` would otherwise carry SQL through).
* ``too_complex``: ``SELECT x || x FROM (SELECT x || x FROM ...)`` doubles with every level. Two
  dozen levels fit in a kilobyte and exhaust the server's memory while it plans, before a
  timeout or a cost estimate can stop it. Every clause is counted, not only the select list.
* ``cartesian_join``: every JOIN has an ON or USING condition (no comma or cross joins).

Then the guard rewrites the statement: every table is qualified with the physical
warehouse schema, every tenant-scoped table becomes a filtered subquery for the caller's
store region (the region is validated against the semantic layer and inserted as a
string literal, never formatted into SQL text), and the outermost query gets
``LIMIT max_rows + 1`` unless it already has a smaller literal limit (the extra row tells
the executor the result was truncated). The output is rendered for the target backend, parsed
once more, and refused unless it reads back as the statement that was checked: the same
queries, tables, names, values and functions in the same places.

Statement timeout, the read-only transaction, the read-only role and the EXPLAIN cost
check are enforced by the executor (executor.py), so they hold even for SQL that did not
come through this guard.
"""

from __future__ import annotations

import logging
import math
import re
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
# Every function a query may call; everything else is refused, whatever it does. The names are
# the PostgreSQL ones (what the generator writes and the error message lists).
_FUNCTION_CLASSES: dict[str, tuple[type[exp.Expression], ...]] = {
    # aggregates
    "count": (exp.Count,),
    "sum": (exp.Sum,),
    "avg": (exp.Avg,),
    "min": (exp.Min,),
    "max": (exp.Max,),
    "stddev": (exp.Stddev, exp.StddevSamp, exp.StddevPop),
    "variance": (exp.Variance, exp.VariancePop),
    "corr": (exp.Corr,),
    "percentile_cont": (exp.PercentileCont,),
    "percentile_disc": (exp.PercentileDisc,),
    # window functions
    "row_number": (exp.RowNumber,),
    "rank": (exp.Rank,),
    "dense_rank": (exp.DenseRank,),
    "percent_rank": (exp.PercentRank,),
    "cume_dist": (exp.CumeDist,),
    "ntile": (exp.Ntile,),
    "lag": (exp.Lag,),
    "lead": (exp.Lead,),
    "first_value": (exp.FirstValue,),
    "last_value": (exp.LastValue,),
    "nth_value": (exp.NthValue,),
    # conditions and numbers
    "coalesce": (exp.Coalesce,),
    "nullif": (exp.Nullif,),
    "greatest": (exp.Greatest,),
    "least": (exp.Least,),
    "abs": (exp.Abs,),
    "round": (exp.Round,),
    "ceil": (exp.Ceil,),
    "floor": (exp.Floor,),
    "trunc": (exp.Trunc,),
    "sign": (exp.Sign,),
    "sqrt": (exp.Sqrt,),
    "power": (exp.Pow,),
    "ln": (exp.Ln,),
    "exp": (exp.Exp,),
    # dates
    "date_trunc": (exp.TimestampTrunc, exp.DateTrunc),
    "extract": (exp.Extract,),
    "to_char": (exp.TimeToStr,),
    "make_date": (exp.DateFromParts,),
    "current_date": (exp.CurrentDate,),
    # text
    "lower": (exp.Lower,),
    "upper": (exp.Upper,),
    "trim": (exp.Trim,),
    "length": (exp.Length,),
    "substring": (exp.Substring,),
    "left": (exp.Left,),
    "right": (exp.Right,),
    "concat": (exp.Concat, exp.ConcatWs),
    "position": (exp.StrPosition,),
}
ALLOWED_FUNCTIONS = tuple(sorted(_FUNCTION_CLASSES))
_ALLOWED_FUNCTION_NODES = frozenset(cls for classes in _FUNCTION_CLASSES.values() for cls in classes)
# sqlglot models these pieces of SQL syntax as functions too
_FUNCTION_LIKE_SYNTAX = frozenset({exp.And, exp.Or, exp.Case, exp.If, exp.Cast, exp.Exists})
# PostgreSQL's functions that take a whole row as their one argument (tests/test_postgres.py compares
# them with the server's list): s.to_jsonb is to_jsonb(s) unless s has a column of that name
_ROW_FUNCTIONS = frozenset(
    """
    any_out any_value anycompatible_out anycompatiblenonarray_out anyelement_out anynonarray_out array_agg
    concat count cume_dist dense_rank first_value hash_record hash_record_extended json_agg json_agg_strict
    json_build_array json_build_object jsonb_agg jsonb_agg_strict jsonb_build_array jsonb_build_object lag
    last_value lead mode num_nonnulls num_nulls percent_rank quote_literal quote_nullable rank record_out
    record_send row_to_json to_json to_jsonb
    """.split()
)
# Values a server fills in although they look like columns: SELECT user, current_role
_SESSION_NAMES = frozenset(
    {
        "user",
        "current_user",
        "session_user",
        "system_user",
        "current_role",
        "current_schema",
        "current_catalog",
        "localtime",
        "localtimestamp",
    }
)
# Everything else a query may be built from. A construct that is not here (OPERATOR(...),
# COLLATE, TABLESAMPLE, LATERAL, VALUES, arrays, JSON paths, E'' and U&'' strings, qualified
# function names, parameters, ...) is refused: the product does not need it, and each is one
# more way to reach the server.
_ALLOWED_SYNTAX = frozenset(
    {
        # queries
        exp.Select,
        exp.Union,
        exp.Intersect,
        exp.Except,
        exp.With,
        exp.CTE,
        exp.Subquery,
        exp.From,
        exp.Join,
        exp.Where,
        exp.Group,
        exp.GroupingSets,
        exp.Rollup,
        exp.Cube,
        exp.Having,
        exp.Order,
        exp.Ordered,
        exp.Limit,
        exp.Fetch,
        exp.LimitOptions,
        exp.Offset,
        exp.Distinct,
        # names and values
        exp.Table,
        exp.TableAlias,
        exp.Alias,
        exp.Column,
        exp.Identifier,
        exp.Star,
        exp.Literal,
        exp.RawString,  # $$text$$, rendered as a plain literal
        exp.Boolean,
        exp.Null,
        exp.Interval,
        exp.Var,  # the unit of INTERVAL, EXTRACT and DATE_TRUNC
        exp.DataType,
        exp.DataTypeParam,
        exp.Paren,
        exp.Tuple,
        # window and aggregate clauses
        exp.Window,
        exp.WindowSpec,
        exp.Filter,
        exp.WithinGroup,
        # operators
        exp.Add,
        exp.Sub,
        exp.Mul,
        exp.Div,
        exp.Mod,
        exp.Neg,
        exp.DPipe,
        exp.Not,
        exp.EQ,
        exp.NEQ,
        exp.GT,
        exp.GTE,
        exp.LT,
        exp.LTE,
        exp.NullSafeEQ,
        exp.NullSafeNEQ,
        exp.Is,
        exp.In,
        exp.Between,
        exp.Like,
        exp.ILike,
        exp.Escape,
        exp.Any,
        exp.All,
    }
)
_ALLOWED_TYPES = frozenset(
    getattr(exp.DataType.Type, name)
    for name in (
        "SMALLINT",
        "INT",
        "BIGINT",
        "DECIMAL",
        "FLOAT",
        "DOUBLE",
        "BOOLEAN",
        "TEXT",
        "VARCHAR",
        "DATE",
        "TIMESTAMP",
        "TIMESTAMPTZ",
        "INTERVAL",
    )
)
# What a model writes by habit and business questions rarely need. Refused like everything off the
# lists, but nothing suspicious: the generator is told and may write the query without it.
ORDINARY_FUNCTIONS = frozenset(
    """
    string_agg array_agg any_value mode median bool_and bool_or grouping covar_pop covar_samp regr_slope
    regr_intercept regr_r2 replace split_part initcap reverse lpad rpad translate starts_with regexp_replace
    regexp_matches ~ ~* age current_time current_timestamp localtimestamp to_date to_timestamp to_number date_bin
    date_add date_sub date_diff datediff dateadd date_format strftime year month quarter week day justify_days
    log log10 cbrt random width_bucket iif ifnull isnull nvl
    """.split()
)
_ORDINARY_SYNTAX = frozenset({exp.Values, exp.Lateral, exp.Array, exp.AtTimeZone, exp.SimilarTo})
_ORDINARY_TYPES = frozenset({exp.DataType.Type.CHAR, exp.DataType.Type.TIME, exp.DataType.Type.TIMETZ})
# Text that the renderer prints as it stands. Anything else has to be a quoted name or a string
# literal, whose quotes the renderer doubles.
_PLAIN_WORD = re.compile(r"[^\W\d][\w$]*")
_PLAIN_NUMBER = re.compile(r"(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d{1,3})?")
_KEYWORDS = re.compile(r"[A-Za-z_]+(?: [A-Za-z_]+)*")  # CURRENT ROW, FULL, PRECEDING, ...
SYSTEM_SCHEMAS = frozenset({"pg_catalog", "information_schema", "pg_toast", "main", "temp", "system", "meta"})
SYSTEM_PREFIXES = ("pg_", "duckdb_", "sqlite_")
LOGICAL_SCHEMA = "warehouse"
# The size of a statement once every column is written out (see _expanded_size); the evaluation's
# largest query measures 542 ...
MAX_EXPANDED_SIZE = 5_000
# ... and the tables and subqueries it reads, a WITH query counted each time it is used. The
# largest reads 5. Planning a join of 20 takes PostgreSQL some 300 MB, a join of 60 over 3 GB.
MAX_TABLE_READS = 20


@dataclass(frozen=True)
class Violation:
    rule: str
    message: str
    ordinary: bool = False  # a construct that is only unsupported: worth another attempt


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
    """The function or operator as PostgreSQL spells it: string_agg, not sqlglot's group_concat."""
    if isinstance(node, exp.Anonymous):
        return str(node.name).lower()
    flags = {k: v for k, v in node.args.items() if isinstance(v, bool)}
    for spelled in (lambda: type(node)(**flags).sql(dialect="postgres").partition("(")[0], node.sql_name):
        try:
            return spelled().strip().lower()
        except Exception:  # not every function can be written without its arguments, or has a name
            continue
    return type(node).__name__.lower()


def _is_plain(node: exp.Expression) -> bool:
    """No part of this node is printed raw unless it is one word, one number or a keyword."""
    if isinstance(node, exp.RawString) or (isinstance(node, exp.Literal) and node.is_string):
        return True
    if isinstance(node, exp.Identifier):
        return bool(node.args.get("quoted")) or _PLAIN_WORD.fullmatch(node.name) is not None
    allowed = _PLAIN_NUMBER if isinstance(node, exp.Literal) else _KEYWORDS
    return all(allowed.fullmatch(value) for value in node.args.values() if isinstance(value, str))


def _syntax_name(kind: type[exp.Expression]) -> str:
    return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", kind.__name__).upper()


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
        self._columns = {name: [c.name.lower() for c in table.columns] for name, table in layer.tables.items()}
        self.physical_schema = physical_schema
        self.dialect = dialect
        self.max_rows = max_rows
        self.max_chars = max_chars
        self._predicates = {
            table: sqlglot.parse_one(predicate, read="postgres") for table, predicate in layer.scoped_tables.items()
        }

    def check(self, sql: str, tenant: str | None = None) -> GuardResult:
        try:
            return self._check(sql, tenant)
        except RecursionError:
            result = GuardResult(allowed=False, sql=sql, tenant=tenant)
            return self._deny(result, "too_complex", "the statement is nested too deeply")

    def _check(self, sql: str, tenant: str | None) -> GuardResult:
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
            self._check_table(table, result, used)
        known = {name for names in self._columns.values() for name in names}
        for query in tree.find_all(exp.Select):  # new names only: a column doesn't vouch for itself
            known.update(_output_name(item) for item in query.expressions if not isinstance(item, exp.Column))
        for names in tree.find_all(exp.TableAlias):
            known.update(column.name.lower() for column in names.args.get("columns") or [])
        for node in tree.walk():
            self._check_node(node, result)
            if isinstance(node, exp.Column):
                self._check_qualified(node, known, result)
        for join in tree.find_all(exp.Join):
            if not join.args.get("on") and not join.args.get("using"):
                target = join.this.sql(dialect="postgres")[:60]
                result.violations.append(
                    Violation("cartesian_join", f"join with {target} has no ON or USING condition")
                )
        if _expanded_size(tree) > MAX_EXPANDED_SIZE or _table_reads(tree, {}) > MAX_TABLE_READS:
            result.violations.append(
                Violation(
                    "too_complex",
                    "the query reads too many tables or repeats expressions through nested queries until they "
                    "grow too large; compute them once, nest less or read less",
                )
            )
        if result.violations:
            result.violations = _dedupe(result.violations)
            result.tables = sorted(used)
            return result

        # rewrite: physical schema, tenant filters, row limit
        for table in tables:
            if table.db or _with_query(table) is None:
                self._rewrite_table(table, tenant)
        result.limit = self._apply_limit(tree)
        result.canonical_sql = tree.sql(dialect="postgres", comments=False)
        if self.dialect == "duckdb":
            # PostgreSQL's plain numeric keeps every decimal, DuckDB's is DECIMAL(18, 3)
            for kind in tree.find_all(exp.DataType):
                if kind.this == exp.DataType.Type.DECIMAL and not kind.expressions:
                    kind.replace(exp.DataType.build("double"))
        result.executable_sql = tree.sql(dialect=self.dialect, comments=False)
        result.tables = sorted(used)
        if not _reads_back(tree, result.canonical_sql, "postgres") or (
            self.dialect != "postgres" and not _reads_back(tree, result.executable_sql, self.dialect)
        ):
            result.canonical_sql = result.executable_sql = None
            return self._deny(result, "syntax_not_allowed", "the statement does not read back as the one checked")
        result.allowed = True
        return result

    # -- checks ---------------------------------------------------------------------------

    @staticmethod
    def _check_node(node: exp.Expression, result: GuardResult) -> None:
        """Functions, types and syntax come from allow lists; the reason names what was refused."""
        kind = type(node)
        if not _is_plain(node):
            result.violations.append(
                Violation("syntax_not_allowed", "a name, unit or number holds text that is not one plain word")
            )
        if isinstance(node, exp.Func):
            if kind not in _ALLOWED_FUNCTION_NODES and kind not in _FUNCTION_LIKE_SYNTAX:
                name = function_name(node)
                what = f"function {name}()" if name[:1].isalpha() or name[:1] == "_" else f"operator {name}"
                result.violations.append(
                    Violation("denied_function", f"{what} is not on the allow list", name in ORDINARY_FUNCTIONS)
                )
        elif kind not in _ALLOWED_SYNTAX:
            if not isinstance(node, _FORBIDDEN_NODES):  # reported as forbidden_statement already
                what = f"{_syntax_name(kind)} is not allowed in a query"
                result.violations.append(Violation("syntax_not_allowed", what, kind in _ORDINARY_SYNTAX))
        elif isinstance(node, exp.DataType):
            if node.this not in _ALLOWED_TYPES:
                what = f"the type {node.sql(dialect='postgres')[:60]} is not allowed"
                result.violations.append(Violation("syntax_not_allowed", what, node.this in _ORDINARY_TYPES))
        elif isinstance(node, exp.LimitOptions):
            if node.args.get("percent") or node.args.get("with_ties"):
                result.violations.append(
                    Violation("syntax_not_allowed", "FETCH FIRST ... PERCENT or WITH TIES is not allowed", True)
                )
        elif isinstance(node, exp.Column):
            name = node.name.lower()
            session_value = name in _SESSION_NAMES and not node.table and not node.this.args.get("quoted")
            # PostgreSQL reads alias.function as function(alias)
            if session_value or name.startswith(SYSTEM_PREFIXES):
                result.violations.append(Violation("denied_function", f"{name} is not a warehouse column"))

    def _check_qualified(self, column: exp.Column, known: set[str], result: GuardResult) -> None:
        """PostgreSQL reads s.to_jsonb as to_jsonb(s) when s has no such column, a function call
        that looks like a column. So the name must be a column, and one that is also the name of a
        function that takes a row must be a column of exactly the table or query it is read from."""
        name = column.name.lower()
        if not column.table or isinstance(column.this, exp.Star):
            return
        if name not in known or (name in _ROW_FUNCTIONS and name not in self._names_of(column)):
            result.violations.append(
                Violation("denied_function", f"{column.table}.{name} is not a column of {column.table}", True)
            )

    def _names_of(self, column: exp.Column) -> list[str]:
        """The columns of what the qualifier of a column stands for; those behind a * are left out."""
        qualifier, node = column.table.lower(), column.parent
        while node is not None:
            if isinstance(node, exp.Select):
                for source in _sources(node):
                    if source.alias_or_name.lower() == qualifier:
                        return self._source_names(source)
            node = node.parent
        return []

    def _source_names(self, source: exp.Expression) -> list[str]:
        if isinstance(source, exp.Table):
            cte = None if source.db else _with_query(source)
            names = (
                self._columns.get(source.name.lower(), []) if cte is None else _renamed(cte, _output_names(cte.this))
            )
        else:
            names = _output_names(source.this)
        return _renamed(source, names)

    def _check_table(self, table: exp.Table, result: GuardResult, used: set[str]) -> None:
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
        if not db and _with_query(table) is not None:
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
        alias = table.args.get("alias")
        joins = table.args.get("joins")
        scoped = (
            exp.select("*")
            .from_(exp.Table(this=exp.to_identifier(name), db=exp.to_identifier(self.physical_schema)))
            .where(predicate)
            .subquery(name)
        )
        if alias is not None:
            scoped.set("alias", alias.copy())  # with its column names, if it has any
        if joins:  # FROM (orders o JOIN stores s ON ...): the joins hang on the table
            table.set("joins", None)
            scoped.set("joins", joins)
        table.replace(scoped)

    def _apply_limit(self, tree: exp.Expression) -> int:
        cap = self.max_rows + 1
        limit = tree.args.get("limit")
        if isinstance(limit, exp.Fetch):  # FETCH FIRST n ROWS ONLY
            limit = exp.Limit(expression=limit.args.get("count") or exp.Literal.number(1))
            tree.set("limit", limit)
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


# What the renderer may write in another way with the same meaning: x::text and CAST(x AS TEXT),
# IIF and CASE, a cast that ROUND needs
_REWORDED = (exp.Cast, exp.DataType, exp.DataTypeParam, exp.Case, exp.If)
# Another dialect also has its own functions and operators. The names in them are compared as a set.
_CLAUSES = (
    *(exp.Query, exp.With, exp.CTE, exp.From, exp.Join, exp.Table, exp.TableAlias, exp.Alias, exp.Where, exp.Group),
    *(exp.Having, exp.Limit, exp.Offset, exp.Window, exp.WindowSpec, exp.Filter),
)
_KNOWN_FUNCTIONS = _ALLOWED_FUNCTION_NODES | _FUNCTION_LIKE_SYNTAX | {exp.DayOfWeek}


def _reads_back(tree: exp.Expression, sql: str, dialect: str) -> bool:
    """Whether the text that will run parses into the statement that was checked. The checks look
    at the tree; this one makes sure that the server gets the same tree, whatever hid in it."""
    try:
        parsed = sqlglot.parse(sql, read=dialect)
    except (ParseError, TokenError):
        return False
    if len(parsed) != 1 or parsed[0] is None:
        return False
    return _outline(tree, dialect) == _outline(parsed[0], dialect)


def _outline(tree: exp.Expression, dialect: str) -> tuple[list[tuple], set[tuple]]:
    ordered, unordered, todo = [], set(), [tree]
    while todo:
        node = todo.pop()
        text: tuple = ()
        if isinstance(node, exp.Literal | exp.RawString):
            kind, text = exp.Literal, (node.name, node.is_string or isinstance(node, exp.RawString))
        elif isinstance(node, exp.Identifier):
            kind, text = exp.Identifier, (node.name, bool(node.args.get("quoted")))
        elif isinstance(node, exp.Var):
            kind, text = exp.Var, (node.name.upper(),)
        else:
            kind = type(node)
            text = tuple(v for _, v in sorted(node.args.items()) if isinstance(v, str))
        entry = (kind.__name__, *text)
        if dialect == "postgres":
            if not isinstance(node, _REWORDED):
                ordered.append(entry)
        elif isinstance(node, exp.Identifier):
            if isinstance(node.parent, exp.Table | exp.TableAlias | exp.Alias):
                ordered.append(entry)
            else:
                unordered.add(entry)
        elif isinstance(node, _CLAUSES):
            ordered.append(entry)
        elif isinstance(node, exp.Func) and kind not in _KNOWN_FUNCTIONS:
            unordered.add(entry)  # never equal: the checked tree has none
        for _, value in sorted(node.args.items(), reverse=True):
            todo.extend(reversed(_nodes(value)))
    return ordered, unordered


@dataclass(frozen=True)
class _Size:
    """How large a query, or something in its FROM, becomes once every column is replaced by the
    expression behind it: its widest column, all its columns together, and all of it."""

    widest: int = 1
    row: int = 1
    total: int = 1


def _folded(name: exp.Expression | None) -> str:
    """A name as PostgreSQL compares it: lower case unless it is quoted."""
    if not isinstance(name, exp.Identifier):
        return ""
    return name.name if name.args.get("quoted") else name.name.lower()


def _with_query(table: exp.Table) -> exp.CTE | None:
    """The WITH query that a table name stands for at this place, or None for a real table. A WITH
    query is known to those after it and to the query it belongs to, not elsewhere or to itself."""
    name, child, node = _folded(table.this), table, table.parent
    while node is not None:
        found = node.expressions if isinstance(node, exp.With) else getattr(node.args.get("with_"), "expressions", [])
        if isinstance(node, exp.With):
            found = found[: next(i for i, cte in enumerate(found) if cte is child)]
        elif child is node.args.get("with_"):
            found = []
        for cte in reversed(found):
            if _folded(cte.args["alias"].this) == name:
                return cte
        child, node = node, node.parent
    return None


def _sources(query: exp.Select) -> list[exp.Expression]:
    """The tables and named subqueries a query reads, also inside parentheses."""
    from_ = query.args.get("from_")
    found, todo = [], [from_.this] if from_ is not None else []
    todo += query.args.get("joins") or []
    while todo:
        item = todo.pop()
        if isinstance(item, exp.Join):
            todo.append(item.this)
            continue
        if isinstance(item, exp.Table) or (isinstance(item, exp.Subquery) and item.alias):
            found.append(item)
        elif isinstance(item, exp.Subquery | exp.Paren):
            todo.append(item.this)
        todo += item.args.get("joins") or []
    return found


def _output_names(query: exp.Expression) -> list[str]:
    """The names PostgreSQL gives the columns of a query, up to the first *."""
    while isinstance(query, exp.SetOperation | exp.Subquery):
        query = query.this
    names: list[str] = []
    for item in query.expressions if isinstance(query, exp.Select) else []:
        if item.is_star:
            break
        names.append(_output_name(item))
    return names


def _output_name(item: exp.Expression) -> str:
    while isinstance(item, exp.Cast | exp.Paren | exp.Window | exp.Filter):
        item = item.this
    if isinstance(item, exp.Func):  # SELECT count(*) makes a column count
        return function_name(item).lower()
    return item.alias_or_name.lower() if isinstance(item, exp.Alias | exp.Column) else ""


def _renamed(source: exp.Expression, names: list[str]) -> list[str]:
    """With the column names an alias gives: FROM t AS a(x, y)."""
    alias = source.args.get("alias")
    given = [c.name.lower() for c in (alias.args.get("columns") or [])] if isinstance(alias, exp.TableAlias) else []
    return given + names[len(given) :]


def _expanded_size(tree: exp.Expression) -> int:
    """The size of the whole statement with every column replaced by the expression behind it and
    every WITH query written out where it is used."""
    row_names = {n.alias_or_name.lower() for n in tree.find_all(exp.Table, exp.Subquery)}

    def expression(node: exp.Expression, source: _Size, aliases: dict[str, int], ctes: dict[str, _Size]) -> int:
        size, todo = 0, [(node, 1)]
        while todo:
            item, times = todo.pop()
            if isinstance(item, exp.Query):
                size += times * query(item, ctes, source).total
            elif isinstance(item, exp.Column | exp.Star):
                size += times * column(item, source, aliases)
            else:
                size += times * (1 + _characters(item) // 16)
                if isinstance(item, exp.Window) and item.alias:  # OVER w
                    size += times * aliases.get(f"window {item.alias.lower()}", 0)
                copied = _copies(item)
                todo.extend((n, times * (copied if n is item.this else 1)) for n in item.iter_expressions())
        return size

    def column(node: exp.Column | exp.Star, source: _Size, aliases: dict[str, int]) -> int:
        name = node.name.lower()
        if isinstance(node, exp.Star) or isinstance(node.this, exp.Star):
            return 1 if isinstance(node.parent, exp.Count) else source.row
        if not node.table and name in row_names:  # a whole row; as text its quotes double as well
            return max(2 * source.row, aliases.get(name, 1))
        return max(source.widest, 1 if node.table else aliases.get(name, 1))

    def read(parts: list[exp.Expression], ctes: dict[str, _Size], outer: _Size) -> tuple[list[_Size], list]:
        """What a FROM or a JOIN reads, inside any parentheses, and the clauses found on the way."""
        found, clauses, todo = [], [], list(parts)
        while todo:
            item = todo.pop()
            if isinstance(item, exp.Select | exp.SetOperation) or item.args.get("with_"):
                found.append(query(item, ctes, outer))
                continue
            if isinstance(item, exp.Table):
                found.append(_Size() if item.db else ctes.get(item.name.lower(), _Size()))
            else:  # JOIN x ON ..., (x JOIN y ON ...), (SELECT ...) LIMIT ...
                clauses += _clauses(item)
                todo += _nodes(item.this)
            todo += item.args.get("joins") or []
        return found, clauses

    def query(node: exp.Expression, ctes: dict[str, _Size], outer: _Size) -> _Size:
        with_, from_ = node.args.get("with_"), node.args.get("from_")
        total = 1
        if with_ is not None:
            ctes = dict(ctes)
            for cte in with_.expressions:
                ctes[cte.alias_or_name.lower()] = size = query(cte.this, ctes, outer)
                total += size.total  # used or not
        if isinstance(node, exp.SetOperation):
            found, clauses = [query(node.this, ctes, outer), query(node.expression, ctes, outer)], []
        else:
            top = from_ if from_ is not None else node if isinstance(node, exp.Subquery) else None
            parts = _nodes(top.this) if top is not None else []
            found, clauses = read(parts + (node.args.get("joins") or []), ctes, outer)
        clauses += _clauses(node)
        source = _Size(max([outer.widest, *(f.widest for f in found)]), max(outer.row, sum(f.row for f in found)))
        # names that stand for a larger expression: named windows, and on DuckDB the columns before
        aliases = {f"window {w.name.lower()}": expression(w, source, {}, ctes) for w in node.args.get("windows") or []}
        total += sum(f.total for f in found)
        widest = row = 1
        if isinstance(node, exp.Select):
            for item in node.expressions:
                size = expression(item, source, aliases, ctes)
                aliases[item.alias_or_name.lower()] = size
                widest, row, total = max(widest, size), row + size, total + size
        elif isinstance(node, exp.SetOperation):
            widest, row = max(f.widest for f in found), max(f.row for f in found)
        else:
            widest, row = source.widest, source.row
        total += sum(expression(c, source, aliases, ctes) * _grouping_sets(c) for c in clauses)
        return _Size(widest, row, total)

    return query(tree, {}, _Size()).total if isinstance(tree, exp.Query) else 1


def _clauses(node: exp.Expression) -> list[exp.Expression]:
    """Everything on a query or join but the parts that are counted by name."""
    named = {"with_", "from_", "joins", "this", "expression", "expressions"}
    return [v for key, value in node.args.items() if key not in named for v in _nodes(value)]


def _nodes(value: object) -> list[exp.Expression]:
    return [v for v in (value if isinstance(value, list) else [value]) if isinstance(v, exp.Expression)]


# PostgreSQL's numeric has up to 147,000 digits, and x || x || x builds every partial text anew
_MANY_DIGITS = 1600
_NUMBERS = (exp.Sum, exp.Count, exp.Avg, exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod, exp.Neg, exp.Round, exp.Trunc)


def _characters(node: exp.Expression) -> int:
    """How long a value this node can make out of short ones. POWER(10::numeric, 131000) and
    '1e131000'::numeric are a few characters here and 131,000 in the result."""
    if isinstance(node, exp.Literal):
        exponent = re.search(r"[eE][+-]?(\d[\d_]*)\s*$", node.name)
        return len(node.name) + (min(int(exponent[1].replace("_", "")[:9]), _MANY_DIGITS) if exponent else 0)
    if isinstance(node, exp.RawString):
        return max(len(node.name), _MANY_DIGITS)
    if isinstance(node, exp.Pow | exp.Exp):
        return _MANY_DIGITS
    if isinstance(node, exp.Round | exp.Trunc):  # ROUND(1, 16000) has 16,000 decimals
        digits = node.args.get("decimals")
        return 0 if digits is None else _digits(digits)
    if isinstance(node, exp.Cast) and node.to.this == exp.DataType.Type.DECIMAL:
        if node.to.expressions:
            return max(_digits(p.this if isinstance(p, exp.DataTypeParam) else p) for p in node.to.expressions)
        value = node.this.unnest()
        while isinstance(value, exp.Filter | exp.Window):  # COUNT(*) FILTER (...) OVER (...)
            value = value.this
        number = isinstance(value, _NUMBERS) or (isinstance(value, exp.Literal) and not value.is_string)
        return 0 if number else _MANY_DIGITS  # it may be text
    return 0


def _digits(node: exp.Expression) -> int:
    if isinstance(node, exp.Neg) and isinstance(node.this, exp.Literal):  # ROUND(x, -2)
        return 0
    return min(int(node.name), _MANY_DIGITS) if isinstance(node, exp.Literal) and node.is_int else _MANY_DIGITS


def _copies(node: exp.Expression) -> int:
    """How often a server writes out the first operand: PostgreSQL turns ``x BETWEEN a AND b`` into
    ``x >= a AND x <= b`` and ``x IN (c, d)`` into ``x = c OR x = d``, DuckDB copies more of them."""
    if isinstance(node, exp.Between):
        return 4 if node.args.get("symmetric") else 2
    if isinstance(node, exp.In):
        return max(4, 1 + sum(not isinstance(e, exp.Literal) for e in node.expressions))
    if isinstance(node, exp.Case):
        return 1 + len(node.args.get("ifs") or [])
    if isinstance(node, exp.Nullif):
        return 3
    if isinstance(node, exp.Count) and isinstance(node.this, exp.Distinct):
        return 3 if len(node.this.expressions) > 1 else 1
    return 4 if isinstance(node.args.get("expression"), exp.Any | exp.All) else 1


def _grouping_sets(node: exp.Expression) -> int:
    """GROUP BY CUBE(a, b, c) is eight groupings; two such lists multiply."""

    def sets(item: exp.Expression) -> int:
        if isinstance(item, exp.Cube):
            return 2 ** min(len(item.expressions), 30)
        if isinstance(item, exp.Rollup):
            return len(item.expressions) + 1
        return sum(sets(e) for e in item.expressions) if isinstance(item, exp.GroupingSets) else 1

    parts = [sets(n) for value in node.args.values() for n in _nodes(value)] if isinstance(node, exp.Group) else []
    return math.prod(parts)


def _table_reads(query: exp.Expression, ctes: dict[str, int]) -> int:
    with_ = query.args.get("with_")
    if with_ is not None:
        ctes = dict(ctes)
        for cte in with_.expressions:
            ctes[cte.alias_or_name.lower()] = max(1, _table_reads(cte.this, ctes))
    count, todo = 0, [n for n in query.iter_expressions() if n is not with_]
    while todo:
        node = todo.pop()
        if isinstance(node, exp.Query) and node.args.get("with_"):
            count += _table_reads(node, ctes)
            continue
        if isinstance(node, exp.Table):
            count += 1 if node.db else ctes.get(node.name.lower(), 1)
        elif isinstance(node, exp.Select) and not node.args.get("from_"):
            count += 1
        todo.extend(node.iter_expressions())
    return count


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
