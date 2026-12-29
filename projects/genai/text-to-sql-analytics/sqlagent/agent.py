# Author: Animesh Kumar Dubey

"""The question -> SQL -> answer loop.

    retrieve schema context -> generate a draft -> (refusal?) -> SQL guard -> EXPLAIN cost
    check -> result cache -> execute (read-only, timed out) -> plausibility check
    -> up to MAX_REPAIRS repairs -> summary, chart, definitions -> audit event

Repairs: a parse error, an unknown table or column, a cartesian join, a plan that is too
expensive, an execution error or timeout, an empty result and an all-NULL result are fed
back to the generator together with the SQL that caused them, and so is ordinary SQL that is
only unsupported (STRING_AGG, AT TIME ZONE; the guard checks every new attempt from the start).
A security violation (DDL or DML, several statements, system catalogs, any other function or
syntax off the allow lists, table functions, other schemas) is never repaired: the run stops as
``blocked``. An unreachable warehouse is not repaired either: no other SQL would help.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from .answer import definitions_payload, llm_summary, suggest_chart, template_summary
from .cache import Cache, ask_key, result_key
from .config import Settings
from .embeddings import Embedder
from .events.publisher import EventSink
from .executor import ExecutionError, Executor, QueryResult
from .generation.models import Generation, Generator
from .guard import GuardResult, SqlGuard
from .llm.base import ChatModel
from .metrics import Registry
from .retrieval import SchemaContext, build_context
from .semantic import SemanticLayer
from .store.base import SchemaIndex
from .text import storable

logger = logging.getLogger(__name__)

REPAIRABLE_RULES = {"parse_error", "table_not_allowed", "cartesian_join", "empty", "too_long", "too_complex"}


@dataclass
class Attempt:
    sql: str
    outcome: str  # ok, blocked, cost, error, timeout, unavailable, empty, null
    problem: str = ""
    guard_rules: list[str] = field(default_factory=list)
    repairable: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {"sql": self.sql, "outcome": self.outcome, "problem": self.problem, "guard_rules": self.guard_rules}


@dataclass
class AskResult:
    query_id: str
    question: str
    user_id: str
    tenant: str | None
    status: str  # answered, empty, refused, blocked, error
    summary: str
    sql: str | None = None
    executed_sql: str | None = None
    columns: list[str] = field(default_factory=list)
    rows: list[list[Any]] = field(default_factory=list)
    row_count: int = 0
    truncated: bool = False
    chart: dict[str, Any] = field(default_factory=dict)
    assumptions: list[str] = field(default_factory=list)
    definitions: list[dict[str, str]] = field(default_factory=list)
    tables: list[str] = field(default_factory=list)
    generator: str = ""
    is_stand_in: bool = True
    prompt_version: str = ""
    example_id: str | None = None
    attempts: list[Attempt] = field(default_factory=list)
    guard: dict[str, Any] = field(default_factory=dict)
    plan_cost: float | None = None
    cache_hit: bool = False
    context: dict[str, Any] = field(default_factory=dict)
    timings_ms: dict[str, float] = field(default_factory=dict)
    data_version: str = ""
    error: str | None = None
    usage: dict[str, Any] = field(default_factory=dict)

    @property
    def repairs(self) -> int:
        return max(0, len(self.attempts) - 1)

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "question": self.question,
            "status": self.status,
            "summary": self.summary,
            "sql": self.sql,
            "executed_sql": self.executed_sql,
            "columns": self.columns,
            "rows": self.rows,
            "row_count": self.row_count,
            "truncated": self.truncated,
            "chart": self.chart,
            "assumptions": self.assumptions,
            "definitions": self.definitions,
            "tables": self.tables,
            "generator": self.generator,
            "is_stand_in": self.is_stand_in,
            "prompt_version": self.prompt_version,
            "example_id": self.example_id,
            "repairs": self.repairs,
            "attempts": [a.to_dict() for a in self.attempts],
            "guard": self.guard,
            "plan_cost": self.plan_cost,
            "cache_hit": self.cache_hit,
            "context": self.context,
            "timings_ms": self.timings_ms,
            "data_version": self.data_version,
            "tenant": self.tenant,
            "error": self.error,
            "usage": self.usage,
        }

    def audit_event(self) -> dict[str, Any]:
        event = {
            "event_id": uuid.uuid4().hex,
            "event_type": "sql.query.executed",
            "occurred_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "query_id": self.query_id,
            "user_id": self.user_id,
            "tenant": self.tenant,
            "question": self.question[:2000],
            "status": self.status,
            "sql": self.sql,
            "executed_sql": self.executed_sql,
            "tables": self.tables[:20],
            "guard_rules": sorted({r for a in self.attempts for r in a.guard_rules})[:20],
            "generator": self.generator or "none",
            "is_stand_in": self.is_stand_in,
            "prompt_version": self.prompt_version,
            "latency_ms": round(self.timings_ms.get("total", 0.0), 3),
            "row_count": self.row_count,
            "repairs": self.repairs,
            "cache_hit": self.cache_hit,
            "plan_cost": self.plan_cost,
            "data_version": self.data_version or "unknown",
            "error": (self.error or None) and self.error[:2000],
        }
        return {k: storable(v) if isinstance(v, str) else v for k, v in event.items()}


DATABASE_AWAY = "the database is not available"


def _public_error(exc: Exception) -> str:
    """What the caller may read. A database driver's message names hosts and logins: log only."""
    if type(exc).__module__.partition(".")[0] == "psycopg" or isinstance(exc, OSError):
        return DATABASE_AWAY
    return f"{type(exc).__name__}: {exc}"[:2000]


class Agent:
    def __init__(
        self,
        settings: Settings,
        layer: SemanticLayer,
        index: SchemaIndex,
        embedder: Embedder,
        generator: Generator,
        executor: Executor,
        cache: Cache,
        *,
        events: EventSink | None = None,
        summary_model: ChatModel | None = None,
        registry: Registry | None = None,
        values: dict[tuple[str, str], list[str]] | None = None,
    ) -> None:
        self.settings = settings
        self.layer = layer
        self.index = index
        self.embedder = embedder
        self.generator = generator
        self.executor = executor
        self.cache = cache
        self.events = events
        self.summary_model = summary_model
        self.registry = registry
        self.values = values or {}
        self.guard = SqlGuard(
            layer,
            physical_schema=settings.warehouse_schema,
            dialect="duckdb" if executor.backend == "duckdb" else "postgres",
            max_rows=settings.max_rows,
            max_chars=settings.max_sql_chars,
        )
        self.max_cost = settings.max_plan_rows if executor.backend == "duckdb" else settings.max_plan_cost
        self._data_version: tuple[float, str] | None = None

    # -- helpers ------------------------------------------------------------------------

    def data_version(self) -> str:
        now = time.monotonic()
        if self._data_version is None or now - self._data_version[0] > 30:
            try:
                self._data_version = (now, self.executor.info().data_version)
            except Exception as exc:  # the warehouse is down: do not cache anything
                logger.warning("could not read the data version: %s", exc)
                return "unknown"
        return self._data_version[1]

    def context(self, question: str) -> SchemaContext:
        vector = self.embedder.embed([question])[0]
        hits = self.index.search(question, vector, self.settings.retrieval_top_k)
        return build_context(
            question,
            hits,
            self.layer,
            max_tables=self.settings.context_max_tables,
            max_examples=self.settings.context_max_examples,
            token_budget=self.settings.context_token_budget,
            values=self.values,
        )

    def _metric(self, name: str, value: float = 1.0, **labels: str) -> None:
        if self.registry is not None:
            self.registry.inc(name, value, labels or None)

    # -- the loop -------------------------------------------------------------------------

    def ask(self, question: str, *, user_id: str = "anonymous", tenant: str | None = None) -> AskResult:
        started = time.perf_counter()
        question = " ".join(question.split())
        result = AskResult(uuid.uuid4().hex, question, user_id, tenant, "error", "")
        result.data_version = self.data_version()
        result.generator = getattr(self.generator, "name", "unknown")
        result.is_stand_in = bool(getattr(self.generator, "is_stand_in", True))
        timings = result.timings_ms
        try:
            t0 = time.perf_counter()
            ctx = self.context(question)
            timings["retrieval"] = (time.perf_counter() - t0) * 1000
            result.context = ctx.to_dict()
            t0 = time.perf_counter()
            generation = self.generator.generate(question, ctx)
            timings["generation"] = (time.perf_counter() - t0) * 1000
            self._absorb(result, generation)
            self._loop(result, ctx, generation)
        except Exception as exc:  # anything unexpected is an error answer, never a 500
            logger.exception("ask failed")
            result.status, result.error = "error", _public_error(exc)
            result.summary = "Something went wrong while answering this question."
            if result.error == DATABASE_AWAY:
                result.summary = "The database is not available; try again in a moment."
        timings["total"] = (time.perf_counter() - started) * 1000
        self._finish(result)
        return result

    def _absorb(self, result: AskResult, generation: Generation) -> None:
        result.generator = generation.generator
        result.prompt_version = generation.prompt_version
        result.example_id = generation.example_id or result.example_id
        for a in generation.draft.assumptions:
            if a not in result.assumptions:
                result.assumptions.append(a)
        names = [d["name"] for d in result.definitions] + list(generation.definitions)
        result.definitions = definitions_payload(self.layer, names)
        for key, value in generation.usage.items():
            result.usage[key] = result.usage.get(key, 0) + value

    def _loop(self, result: AskResult, ctx: SchemaContext, generation: Generation) -> None:
        draft = generation.draft
        while True:
            if draft.cannot_answer:
                result.status, result.summary = "refused", draft.cannot_answer
                return
            attempt = self._attempt(result, draft.sql)
            result.attempts.append(attempt)
            if attempt.outcome == "ok":
                return
            if attempt.outcome == "blocked" and not attempt.repairable:
                result.status = "blocked"
                result.summary = f"The generated SQL was blocked by the guard: {attempt.problem}"
                self._metric("sql_guard_blocks_total", rule=attempt.guard_rules[0] if attempt.guard_rules else "?")
                return
            if attempt.outcome == "unavailable" or len(result.attempts) > self.settings.max_repairs:
                self._give_up(result, attempt)
                return
            t0 = time.perf_counter()
            repaired = self.generator.repair(result.question, ctx, attempt.sql, attempt.problem)
            result.timings_ms["generation"] = (
                result.timings_ms.get("generation", 0.0) + (time.perf_counter() - t0) * 1000
            )
            self._metric("sql_repairs_total", outcome=attempt.outcome)
            if repaired is None or (
                repaired.draft.sql.strip() == attempt.sql.strip() and not repaired.draft.cannot_answer
            ):
                self._give_up(result, attempt)
                return
            self._absorb(result, repaired)
            draft = repaired.draft

    def _give_up(self, result: AskResult, attempt: Attempt) -> None:
        if attempt.outcome in {"empty", "null"}:
            result.status = "empty"
            result.summary = "The query ran but returned no rows for this question."
            return
        if attempt.outcome in {"blocked", "cost"}:
            result.status = "blocked"
            result.summary = f"The generated SQL was blocked: {attempt.problem}"
            self._metric(
                "sql_guard_blocks_total", rule=attempt.guard_rules[0] if attempt.guard_rules else attempt.outcome
            )
            return
        result.status, result.error = "error", attempt.problem
        result.summary = f"The query failed: {attempt.problem}"

    def _attempt(self, result: AskResult, sql: str) -> Attempt:
        guard: GuardResult = self.guard.check(sql, result.tenant)
        result.sql = sql
        result.tables = guard.tables
        result.guard = {
            "allowed": guard.allowed,
            "violations": [{"rule": v.rule, "message": v.message} for v in guard.violations],
            "limit": guard.limit,
            "tenant": result.tenant,
        }
        if not guard.allowed:
            repairable = all(v.ordinary or v.rule in REPAIRABLE_RULES for v in guard.violations)
            return Attempt(sql, "blocked", guard.error_message(), guard.rules, repairable)
        executable = guard.executable_sql
        result.executed_sql = executable
        key = result_key(result.data_version, executable)
        cacheable = result.data_version != "unknown"
        cached = self.cache.get(key) if cacheable else None
        if cached is not None:
            self._metric("sql_result_cache_total", outcome="hit")
            data = json.loads(cached)
            query_result = QueryResult.from_dict(data)
            result.plan_cost = query_result.plan_cost
            result.cache_hit = True
        else:
            if cacheable:
                self._metric("sql_result_cache_total", outcome="miss")
            t0 = time.perf_counter()
            try:
                cost = self.executor.explain(executable)
            except ExecutionError as exc:
                if exc.kind == "unavailable":
                    return Attempt(sql, "unavailable", str(exc))
                return Attempt(sql, "error", f"EXPLAIN failed: {exc}")
            result.plan_cost = cost
            if cost > self.max_cost:
                unit = getattr(self.executor, "cost_unit", "cost")
                return Attempt(
                    sql,
                    "cost",
                    f"the estimated plan cost {cost:,.0f} ({unit}) is above the limit "
                    f"{self.max_cost:,.0f}; add filters or aggregate further",
                    ["cost_limit"],
                )
            try:
                query_result = self.executor.execute(executable, self.settings.max_rows)
            except ExecutionError as exc:
                outcome = exc.kind if exc.kind in {"timeout", "unavailable"} else "error"
                if exc.kind in {"permission", "read_only"}:
                    return Attempt(sql, "blocked", str(exc), [exc.kind], repairable=False)
                return Attempt(sql, outcome, str(exc))
            finally:
                result.timings_ms["execution"] = (time.perf_counter() - t0) * 1000
            query_result.plan_cost = cost
            if cacheable:
                self.cache.set(key, json.dumps(query_result.to_dict(), default=str), self.settings.result_cache_ttl_s)
        result.columns, result.rows = query_result.columns, query_result.rows
        result.row_count, result.truncated = query_result.row_count, query_result.truncated
        if query_result.row_count == 0:
            return Attempt(sql, "empty", "the query returned no rows; check filter values and date ranges")
        if all(v is None for row in query_result.rows for v in row):
            return Attempt(sql, "null", "the query returned only NULL values; check joins and filters")
        result.status = "answered"
        result.summary = self._summary(result, query_result)
        result.chart = suggest_chart(query_result, self.layer)
        return Attempt(sql, "ok")

    def _summary(self, result: AskResult, query_result: QueryResult) -> str:
        if self.summary_model is not None and self.settings.summary_use_llm:
            text = llm_summary(
                self.summary_model,
                result.question,
                result.sql or "",
                query_result,
                [d["name"] for d in result.definitions],
            )
            if text:
                return text
        return template_summary(result.question, query_result, self.layer)

    def _finish(self, result: AskResult) -> None:
        if result.status != "answered":
            result.chart = result.chart or {"kind": "table", "reason": result.status}
        self._metric("sql_questions_total", status=result.status, generator=result.generator.split(":")[0])
        if self.registry is not None:
            self.registry.observe("sql_ask_duration_seconds", result.timings_ms.get("total", 0.0) / 1000)
            if "execution" in result.timings_ms:
                self.registry.observe("sql_execution_duration_seconds", result.timings_ms["execution"] / 1000)
        self.cache.set(
            ask_key(result.query_id),
            json.dumps(
                {
                    "question": result.question,
                    "sql": result.sql,
                    "user_id": result.user_id,
                    "tenant": result.tenant,
                    "status": result.status,
                }
            ),
            7 * 24 * 3600,
        )
        if self.events is not None:
            try:
                self.events.query_executed(result.audit_event())
            except Exception as exc:  # the answer is still returned; the failure is counted
                logger.warning("audit event failed: %s", exc)
                self._metric("sql_events_failed_total", topic="query_executed")
