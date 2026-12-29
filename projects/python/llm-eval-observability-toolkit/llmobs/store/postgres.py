# Postgres store, the system of record when DATABASE_URL is set. Spans and their outbox events
# are written in one transaction (INSERT ... ON CONFLICT DO NOTHING RETURNING tells which spans
# were new, and only those get an event); evaluator results and alert transitions are keyed so a
# replay changes nothing. Window queries use partial indexes on llm span end time and read only the
# columns they need. Every call is bounded: a short wait for a pooled connection, a statement
# timeout, and TCP settings that notice a host that vanished without closing its connections.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from llmobs.store.base import (
    OFFLINE_APP,
    AlertRow,
    EvalPoint,
    EvalRow,
    LlmPoint,
    OutboxEvent,
    SpanRow,
    TraceFilter,
)
from llmobs.store.memory import run_summary, summary_sort_key
from llmobs.util import parse_iso

log = logging.getLogger("llmobs.store.postgres")

_SPAN_COLS = (
    "span_id, trace_id, parent_span_id, name, kind, start_ns, end_ns, duration_ms, status, "
    "status_message, app, route, model, input_tokens, output_tokens, cost_usd, attributes, received_at"
)
# The trace list shows no attribute, so it does not read the prompts and completions.
_LIST_COLS = _SPAN_COLS.replace("attributes", "'{}'::jsonb AS attributes")

POOL_TIMEOUT_S = 3.0  # wait for a pooled connection; readiness and metrics must answer when the store is down
STATEMENT_TIMEOUT_MS = 30_000
RECONNECT_TIMEOUT_S = 15.0  # give up a reconnect attempt; the next caller starts a new one at once
_CONNECT = {
    "connect_timeout": 5,
    "keepalives": 1,
    "keepalives_idle": 10,
    "keepalives_interval": 5,
    "keepalives_count": 3,
    "tcp_user_timeout": 15_000,
}
_RELAY_LOCK = 7_302_514_002  # the relay's advisory lock id is a hash of the schema name with this seed
# The lock is held by an open transaction while the broker answers (at most 10 s); a relay whose host
# vanished loses it after this time.
_RELAY_IDLE_TIMEOUT_MS = 60_000
_RELAY_BATCH_BYTES = 16 * 1024 * 1024
_CLEANUP_ROWS = 1000


def _span(row: dict[str, Any]) -> SpanRow:
    return SpanRow(
        row["span_id"],
        row["trace_id"],
        row["parent_span_id"],
        row["name"],
        row["kind"],
        int(row["start_ns"]),
        int(row["end_ns"]),
        float(row["duration_ms"]),
        row["status"],
        row["status_message"],
        row["app"],
        row["route"],
        row["model"],
        row["input_tokens"],
        row["output_tokens"],
        row["cost_usd"],
        row["attributes"],
        row["received_at"].astimezone(UTC),
    )


def _eval(row: dict[str, Any]) -> EvalRow:
    return EvalRow(
        row["span_id"],
        row["trace_id"],
        row["evaluator"],
        row["passed"],
        row["score"],
        row["reason"],
        row["app"],
        row["route"],
        row["model"],
        int(row["span_end_ns"]),
        row["evaluated_at"].astimezone(UTC),
    )


def _alert(row: dict[str, Any]) -> AlertRow:
    def tz(v: Any) -> Any:
        return v.astimezone(UTC) if v is not None else None

    return AlertRow(
        row["alert_id"],
        row["rule"],
        row["type"],
        row["fingerprint"],
        row["severity"],
        row["state"],
        row["value"],
        row["threshold"],
        row["labels"],
        tz(row["started_at"]),
        tz(row["fired_at"]),
        tz(row["resolved_at"]),
        tz(row["last_evaluated_at"]),
        row["summary"],
    )


def _filters(app: str | None, route: str | None, model: str | None) -> tuple[str, list[Any]]:
    clauses, params = [], []
    if app is None:
        clauses.append("app IS DISTINCT FROM %s")
        params.append(OFFLINE_APP)
    for col, value in (("app", app), ("route", route), ("model", model)):
        if value is not None:
            clauses.append(f"{col} = %s")
            params.append(value)
    return ("".join(" AND " + c for c in clauses), params)


class PostgresStore:
    kind = "postgres"

    def __init__(self, database_url: str, schema: str = "public", min_size: int = 1, max_size: int = 8) -> None:
        # search_path per connection so tests can run in a schema of their own.
        self.pool = ConnectionPool(
            database_url,
            min_size=min_size,
            max_size=max_size,
            open=True,
            timeout=POOL_TIMEOUT_S,
            reconnect_timeout=RECONNECT_TIMEOUT_S,
            kwargs={
                "options": f"-c search_path={schema} -c statement_timeout={STATEMENT_TIMEOUT_MS}",
                "row_factory": dict_row,
                **_CONNECT,
            },
        )
        self.schema = schema

    def ping(self) -> bool:
        try:
            with self.pool.connection(timeout=2) as conn:
                conn.execute("SELECT 1")
            return True
        except Exception as exc:
            log.warning("postgres ping failed", extra={"error": str(exc)})
            return False

    # ------------------------------------------------------------ spans

    def insert_spans(self, rows: list[SpanRow], events_for: Callable[[SpanRow], list[OutboxEvent]]) -> set[str]:
        if not rows:
            return set()
        by_id: dict[str, SpanRow] = {}
        for r in rows:
            by_id.setdefault(r.span_id, r)
        new: set[str] = set()
        with self.pool.connection() as conn, conn.transaction():
            for r in by_id.values():
                cur = conn.execute(
                    f"INSERT INTO spans ({_SPAN_COLS}) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                    "ON CONFLICT (span_id) DO NOTHING RETURNING span_id",
                    (
                        r.span_id,
                        r.trace_id,
                        r.parent_span_id,
                        r.name,
                        r.kind,
                        r.start_ns,
                        r.end_ns,
                        r.duration_ms,
                        r.status,
                        r.status_message,
                        r.app,
                        r.route,
                        r.model,
                        r.input_tokens,
                        r.output_tokens,
                        r.cost_usd,
                        Jsonb(r.attributes),
                        r.received_at,
                    ),
                )
                if cur.fetchone() is None:
                    continue
                new.add(r.span_id)
                for e in events_for(r):
                    self._outbox_insert(conn, e)
        return new

    @staticmethod
    def _outbox_insert(conn: Any, e: OutboxEvent) -> None:
        conn.execute(
            "INSERT INTO outbox (topic, msg_key, payload, headers) VALUES (%s, %s, %s, %s)",
            (e.topic, e.key, Jsonb(e.payload), Jsonb(e.headers)),
        )

    def get_trace(self, trace_id: str) -> list[SpanRow]:
        with self.pool.connection() as conn:
            rows = conn.execute(f"SELECT {_SPAN_COLS} FROM spans WHERE trace_id = %s", (trace_id,)).fetchall()
        return [_span(r) for r in rows]

    def find_traces(self, f: TraceFilter) -> list[list[SpanRow]]:
        having, params = [], []
        for col, value in (("route", f.route), ("app", f.app), ("model", f.model)):
            if value is not None:
                having.append(f"bool_or({col} = %s)")
                params.append(value)
        if f.status == "ERROR":
            having.append("bool_or(status = 'ERROR')")
        elif f.status == "OK":
            having.append("NOT bool_or(status = 'ERROR')")
        if f.min_latency_ms is not None:
            # root span duration, or latest end minus earliest start when the root is missing
            having.append(
                "coalesce(max(duration_ms) FILTER (WHERE parent_span_id IS NULL), (max(end_ns) - min(start_ns)) / 1e6) >= %s"
            )
            params.append(f.min_latency_ms)
        query = (
            "SELECT trace_id FROM spans GROUP BY trace_id"
            + (" HAVING " + " AND ".join(having) if having else "")
            + " ORDER BY min(start_ns) DESC, trace_id DESC LIMIT %s"
        )
        with self.pool.connection() as conn:
            ids = [r["trace_id"] for r in conn.execute(query, (*params, f.limit)).fetchall()]
            if not ids:
                return []
            rows = conn.execute(f"SELECT {_LIST_COLS} FROM spans WHERE trace_id = ANY(%s)", (ids,)).fetchall()
        grouped: dict[str, list[SpanRow]] = defaultdict(list)
        for r in rows:
            grouped[r["trace_id"]].append(_span(r))
        return sorted(grouped.values(), key=summary_sort_key, reverse=True)

    def llm_points(
        self, start_ns: int, end_ns: int, app: str | None = None, route: str | None = None, model: str | None = None
    ) -> list[LlmPoint]:
        extra, params = _filters(app, route, model)
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT end_ns, duration_ms, status, app, route, model, input_tokens, output_tokens, cost_usd "
                "FROM spans WHERE kind = 'llm' AND end_ns > %s AND end_ns <= %s" + extra,
                (start_ns, end_ns, *params),
            ).fetchall()
        return [
            LlmPoint(
                int(r["end_ns"]),
                float(r["duration_ms"]),
                r["status"],
                r["app"],
                r["route"],
                r["model"],
                r["input_tokens"],
                r["output_tokens"],
                r["cost_usd"],
            )
            for r in rows
        ]

    def cost_sum(
        self, start_ns: int, end_ns: int, app: str | None = None, route: str | None = None, model: str | None = None
    ) -> Decimal:
        extra, params = _filters(app, route, model)
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT coalesce(sum(cost_usd), 0) AS total FROM spans WHERE kind = 'llm' AND end_ns > %s AND end_ns <= %s"
                + extra,
                (start_ns, end_ns, *params),
            ).fetchone()
        return row["total"]

    def latest_end_ns(self, not_after_ns: int) -> int | None:
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT max(end_ns) AS m FROM spans WHERE end_ns <= %s AND app IS DISTINCT FROM %s", (not_after_ns, OFFLINE_APP)
            ).fetchone()
        return int(row["m"]) if row and row["m"] is not None else None

    # ------------------------------------------------------------ evaluator results

    def insert_evals(self, rows: Iterable[EvalRow]) -> list[EvalRow]:
        new = []
        rows = list(rows)
        if not rows:
            return []
        with self.pool.connection() as conn, conn.transaction():
            for r in rows:
                cur = conn.execute(
                    "INSERT INTO eval_results (span_id, evaluator, trace_id, passed, score, reason, app, route, model, "
                    "span_end_ns, evaluated_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                    "ON CONFLICT (span_id, evaluator) DO NOTHING",
                    (
                        r.span_id,
                        r.evaluator,
                        r.trace_id,
                        r.passed,
                        r.score,
                        r.reason,
                        r.app,
                        r.route,
                        r.model,
                        r.span_end_ns,
                        r.evaluated_at,
                    ),
                )
                if cur.rowcount:
                    new.append(r)
        return new

    def evals(
        self,
        start_ns: int,
        end_ns: int,
        evaluator: str | None = None,
        app: str | None = None,
        route: str | None = None,
        model: str | None = None,
    ) -> list[EvalPoint]:
        extra, params = _filters(app, route, model)
        if evaluator is not None:
            extra += " AND evaluator = %s"
            params.append(evaluator)
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT evaluator, passed, app, route, model FROM eval_results WHERE span_end_ns > %s AND span_end_ns <= %s"
                + extra,
                (start_ns, end_ns, *params),
            ).fetchall()
        return [EvalPoint(r["evaluator"], r["passed"], r["app"], r["route"], r["model"]) for r in rows]

    def evals_for_trace(self, trace_id: str) -> list[EvalRow]:
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT * FROM eval_results WHERE trace_id = %s", (trace_id,)).fetchall()
        return [_eval(r) for r in rows]

    # ------------------------------------------------------------ alerts

    def open_alert(self, rule: str) -> AlertRow | None:
        with self.pool.connection() as conn:
            row = conn.execute("SELECT * FROM alerts WHERE rule = %s AND state IN ('pending', 'firing')", (rule,)).fetchone()
        return _alert(row) if row else None

    def transition_alert(self, a: AlertRow, expected: str | None, events: list[OutboxEvent]) -> bool:
        try:
            with self.pool.connection() as conn, conn.transaction():
                if expected is None:
                    # The same alert id again is the same day replayed: its resolved row is reopened, and
                    # alert_events below keeps its transitions from being published a second time.
                    cur = conn.execute(
                        "INSERT INTO alerts (alert_id, rule, type, fingerprint, severity, state, value, threshold, labels, "
                        "started_at, fired_at, resolved_at, last_evaluated_at, summary) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (alert_id) DO UPDATE SET "
                        "state = EXCLUDED.state, value = EXCLUDED.value, fired_at = EXCLUDED.fired_at, "
                        "resolved_at = EXCLUDED.resolved_at, last_evaluated_at = EXCLUDED.last_evaluated_at "
                        "WHERE alerts.state = 'resolved'",
                        (
                            a.alert_id,
                            a.rule,
                            a.type,
                            a.fingerprint,
                            a.severity,
                            a.state,
                            a.value,
                            a.threshold,
                            Jsonb(a.labels),
                            a.started_at,
                            a.fired_at,
                            a.resolved_at,
                            a.last_evaluated_at,
                            a.summary,
                        ),
                    )
                else:
                    cur = conn.execute(
                        "UPDATE alerts SET state = %s, value = %s, fired_at = %s, resolved_at = %s, last_evaluated_at = %s "
                        "WHERE alert_id = %s AND state = %s",
                        (a.state, a.value, a.fired_at, a.resolved_at, a.last_evaluated_at, a.alert_id, expected),
                    )
                if not cur.rowcount:
                    return False
                for e in events:
                    state = e.payload.get("state", "")
                    cur = conn.execute(
                        "INSERT INTO alert_events (alert_id, state, event_at) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                        (a.alert_id, state, a.last_evaluated_at),
                    )
                    if cur.rowcount:  # a transition is published once, even if two engines both saw it
                        self._outbox_insert(conn, e)
        except psycopg.errors.UniqueViolation:  # another engine opened an alert of this rule (one open alert per rule)
            return False
        return True

    def touch_alert(self, alert_id: str, state: str, value: float | None, at: datetime) -> None:
        with self.pool.connection() as conn:
            conn.execute(
                "UPDATE alerts SET value = %s, last_evaluated_at = %s WHERE alert_id = %s AND state = %s",
                (value, at, alert_id, state),
            )

    def delete_alert(self, alert_id: str) -> bool:
        with self.pool.connection() as conn:
            cur = conn.execute("DELETE FROM alerts WHERE alert_id = %s AND state = 'pending'", (alert_id,))
            return bool(cur.rowcount)

    def firing_rules(self) -> set[str]:
        with self.pool.connection() as conn:
            return {r["rule"] for r in conn.execute("SELECT rule FROM alerts WHERE state = 'firing'").fetchall()}

    def list_alerts(self, state: str | None = None, rule: str | None = None) -> list[AlertRow]:
        clauses, params = [], []
        if state is not None:
            clauses.append("state = %s")
            params.append(state)
        if rule is not None:
            clauses.append("rule = %s")
            params.append(rule)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self.pool.connection() as conn:
            rows = conn.execute(f"SELECT * FROM alerts{where} ORDER BY started_at DESC, rule", params).fetchall()
        return [_alert(r) for r in rows]

    # ------------------------------------------------------------ outbox

    @contextmanager
    def relay_lock(self) -> Iterator[bool]:
        """A transaction-scoped advisory lock, so it is released with the round or with its connection."""
        with self.pool.connection() as conn, conn.transaction():
            conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {_RELAY_IDLE_TIMEOUT_MS}")
            row = conn.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, %s)) AS mine", (self.schema, _RELAY_LOCK)
            ).fetchone()
            yield bool(row["mine"])

    def outbox_batch(self, limit: int = 200) -> list[OutboxEvent]:
        # Bounded by rows and by bytes: one event may be close to 1 MB.
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT id, topic, msg_key, payload, headers FROM ("
                "  SELECT *, sum(octet_length(payload::text)) OVER (ORDER BY id) AS bytes, row_number() OVER (ORDER BY id) AS n"
                "  FROM (SELECT id, topic, msg_key, payload, headers FROM outbox WHERE published_at IS NULL"
                "        ORDER BY id LIMIT %s) AS oldest) AS sized "
                "WHERE bytes <= %s OR n = 1 ORDER BY id",
                (limit, _RELAY_BATCH_BYTES),
            ).fetchall()
        return [OutboxEvent(r["topic"], r["msg_key"], r["payload"], r["headers"], r["id"]) for r in rows]

    def outbox_mark_published(self, ids: list[int]) -> None:
        if not ids:
            return
        with self.pool.connection() as conn:
            conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", (ids,))

    def outbox_mark_failed(self, reasons: dict[int, str]) -> None:
        with self.pool.connection() as conn, conn.transaction():
            for event_id, reason in reasons.items():
                # published_at too: a relay of the previous version then leaves the row alone.
                conn.execute("UPDATE outbox SET published_at = now(), error = %s WHERE id = %s", (reason[:500], event_id))

    def outbox_pending(self) -> int:
        with self.pool.connection() as conn:
            row = conn.execute("SELECT count(*) AS n FROM outbox WHERE published_at IS NULL").fetchone()
        return int(row["n"])

    def outbox_cleanup(self, older_than_days: float) -> int:
        """Events leave the queue in id order, so the ones to delete are at the start of the table."""
        deleted = 0
        while True:
            with self.pool.connection() as conn:
                cur = conn.execute(
                    "DELETE FROM outbox WHERE id IN (SELECT id FROM outbox ORDER BY id LIMIT %s) "
                    "AND published_at < now() - make_interval(secs => %s)",
                    (_CLEANUP_ROWS, older_than_days * 86400),
                )
            deleted += cur.rowcount
            if cur.rowcount < _CLEANUP_ROWS:
                return deleted

    # ------------------------------------------------------------ offline runs

    def save_run(self, report: dict[str, Any]) -> None:
        with self.pool.connection() as conn:
            conn.execute(
                "INSERT INTO offline_runs (run_id, created_at, report) VALUES (%s, %s, %s) "
                "ON CONFLICT (run_id) DO UPDATE SET created_at = EXCLUDED.created_at, report = EXCLUDED.report",
                (report["run_id"], parse_iso(report["created_at"]), Jsonb(report)),
            )

    def list_runs(self) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT report FROM offline_runs ORDER BY created_at DESC, run_id DESC").fetchall()
        return [run_summary(r["report"]) for r in rows]

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self.pool.connection() as conn:
            row = conn.execute("SELECT report FROM offline_runs WHERE run_id = %s", (run_id,)).fetchone()
        return row["report"] if row else None

    def close(self) -> None:
        self.pool.close()
