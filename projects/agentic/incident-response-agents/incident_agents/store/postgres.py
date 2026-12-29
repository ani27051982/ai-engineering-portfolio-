# Author: Animesh Kumar Dubey

"""PostgreSQL (with pgvector) as the system of record.

Same methods as ``MemoryStore``. Every write is one transaction with parameterised SQL. A
checkpoint, its step row, the run row and the incident row are written together, after checking
the run's fencing token with a conditional UPDATE, so a worker whose lock expired cannot write.
The audit chain is appended under the row lock of ``audit_head`` (gapless across workers), and
the database itself refuses updates, deletes and links that do not chain. An approval, its
decision and the outcome of an action are written in one transaction with their audit entry.

Every wait has an end: for a connection, for a statement, for a lock, and for a server that vanished
without closing its connections (TCP keepalives and ``tcp_user_timeout``).
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

import numpy as np
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.errors import UniqueViolation
from psycopg.rows import dict_row
from psycopg.types.json import Json
from psycopg_pool import ConnectionPool

from ..engine.graph import Checkpoint
from ..llm.base import LLMError
from ..models import TERMINAL_STATUSES
from ..policy.audit import build_entry, format_ts
from ..rag.knowledge import incident_hit, runbook_hit
from ..rag.retrieval import Doc, Embedder, rrf
from .base import (
    RECOVERY_BATCH,
    ConflictError,
    StaleFenceError,
    _incident_fields,
    _step_detail,
)
from .migrate import check_schema_name

log = logging.getLogger("incident_agents.store")

_INCIDENT_COLUMNS = {"status", "severity", "duplicate_of", "hypothesis", "title"}

# libpq settings, used unless DATABASE_URL sets them itself
_CONNECT_DEFAULTS = {
    "connect_timeout": 5,
    "keepalives_idle": 10,
    "keepalives_interval": 5,
    "keepalives_count": 3,
    "tcp_user_timeout": 15_000,  # ms
}


def _jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def _row(row: dict[str, Any] | None) -> dict[str, Any] | None:
    return {k: _jsonable(v) for k, v in row.items()} if row else None


def vector_literal(vec: np.ndarray) -> str:
    return "[" + ",".join(f"{float(x):.6f}" for x in vec) + "]"


class PgStore:
    backend = "postgres"

    def __init__(self, conninfo: str, schema: str = "public", pool_max: int = 5) -> None:
        self.schema = check_schema_name(schema)

        def configure(conn: Any) -> None:
            conn.execute(
                sql.SQL("SET search_path TO {}, public").format(sql.Identifier(self.schema))
            )
            conn.execute("SET statement_timeout = '30s'")
            conn.execute("SET lock_timeout = '10s'")
            conn.execute("SET idle_in_transaction_session_timeout = '30s'")
            conn.commit()

        given = conninfo_to_dict(conninfo)
        self.pool = ConnectionPool(
            conninfo,
            min_size=1,
            max_size=pool_max,
            open=True,
            timeout=10.0,
            configure=configure,
            # a connection that died with the previous server is replaced, not handed out
            check=ConnectionPool.check_connection,
            kwargs={
                "row_factory": dict_row,
                **{k: v for k, v in _CONNECT_DEFAULTS.items() if k not in given},
            },
        )

    def close(self) -> None:
        self.pool.close()

    def ping(self) -> bool:
        try:
            with self.pool.connection(timeout=3) as conn:
                conn.execute("SELECT 1")
            return True
        except Exception:  # noqa: BLE001 - readiness reports any failure as not ready
            return False

    # incidents --------------------------------------------------------------------------------

    def create_incident(
        self, incident: dict[str, Any], alert: dict[str, Any], run: dict[str, Any] | None = None
    ) -> None:
        try:
            with self.pool.connection() as conn, conn.transaction():
                self._create_incident(conn, incident, alert)
                if run:
                    self._create_run(conn, run)
        except UniqueViolation as exc:
            raise ConflictError(f"incident {incident['id']} or its alert exists") from exc

    @staticmethod
    def _create_incident(conn: Any, incident: dict[str, Any], alert: dict[str, Any]) -> None:
        conn.execute(
            "INSERT INTO incidents (id, fingerprint, scenario, service, signal, title, status,"
            " severity, alert) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                incident["id"],
                incident["fingerprint"],
                incident["scenario"],
                incident["service"],
                incident["signal"],
                incident["title"],
                incident["status"],
                incident.get("severity"),
                Json(alert),
            ),
        )
        conn.execute(
            "INSERT INTO incident_alerts (alert_id, incident_id, alert) VALUES (%s, %s, %s)",
            (alert["alert_id"], incident["id"], Json(alert)),
        )

    def get_incident(self, incident_id: str) -> dict[str, Any] | None:
        with self.pool.connection() as conn:
            return _row(
                conn.execute("SELECT * FROM incidents WHERE id = %s", (incident_id,)).fetchone()
            )

    def update_incident(self, incident_id: str, **fields: Any) -> None:
        with self.pool.connection() as conn, conn.transaction():
            self._update_incident(conn, incident_id, fields)

    def _update_incident(self, conn: Any, incident_id: str, fields: dict[str, Any]) -> None:
        cols = {k: v for k, v in fields.items() if k in _INCIDENT_COLUMNS}
        if not cols:
            return
        sets = [sql.SQL("{} = %s").format(sql.Identifier(k)) for k in cols]
        values = [Json(v) if k == "hypothesis" and v is not None else v for k, v in cols.items()]
        closing = sql.SQL("")
        if cols.get("status") in TERMINAL_STATUSES:
            closing = sql.SQL(", closed_at = coalesce(closed_at, now())")
        conn.execute(
            sql.SQL("UPDATE incidents SET {}, updated_at = now(){} WHERE id = %s").format(
                sql.SQL(", ").join(sets), closing
            ),
            [*values, incident_id],
        )

    def list_incidents(self, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            if status:
                rows = conn.execute(
                    "SELECT * FROM incidents WHERE status = %s ORDER BY created_at DESC LIMIT %s",
                    (status, limit),
                )
            else:
                rows = conn.execute(
                    "SELECT * FROM incidents ORDER BY created_at DESC LIMIT %s", (limit,)
                )
            return [_row(r) for r in rows.fetchall()]  # type: ignore[misc]

    def status_counts(self) -> dict[str, int]:
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT status, count(*) AS n FROM incidents GROUP BY status")
            return {r["status"]: r["n"] for r in rows.fetchall()}

    def incidents_without_run(self, older_than_s: float) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT i.* FROM incidents i WHERE i.status IN ('running', 'awaiting_approval') "
                "AND i.updated_at < now() - make_interval(secs => %s) "
                "AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.incident_id = i.id) "
                "ORDER BY i.created_at LIMIT %s",
                (older_than_s, RECOVERY_BATCH),
            )
            return [_row(r) for r in rows.fetchall()]  # type: ignore[misc]

    def open_incidents(self, scenario: str) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM incidents WHERE scenario = %s AND status IN "
                "('running', 'awaiting_approval') ORDER BY created_at",
                (scenario,),
            )
            return [_row(r) for r in rows.fetchall()]  # type: ignore[misc]

    def incident_for_alert(self, alert_id: str) -> str | None:
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT incident_id FROM incident_alerts WHERE alert_id = %s", (alert_id,)
            ).fetchone()
            return row["incident_id"] if row else None

    def attach_alert(self, incident_id: str, alert: dict[str, Any]) -> bool:
        with self.pool.connection() as conn, conn.transaction():
            cur = conn.execute(
                "INSERT INTO incident_alerts (alert_id, incident_id, alert) "
                "VALUES (%s, %s, %s) ON CONFLICT (alert_id) DO NOTHING",
                (alert["alert_id"], incident_id, Json(alert)),
            )
            return cur.rowcount == 1

    def alerts_for(self, incident_id: str) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT alert FROM incident_alerts WHERE incident_id = %s ORDER BY received_at",
                (incident_id,),
            ).fetchall()
            return [r["alert"] for r in rows]

    # runs -------------------------------------------------------------------------------------

    def create_run(self, run: dict[str, Any]) -> None:
        """Does nothing if the run exists: two workers may adopt the same incident at once."""
        with self.pool.connection() as conn, conn.transaction():
            self._create_run(conn, run)

    @staticmethod
    def _create_run(conn: Any, run: dict[str, Any]) -> None:
        conn.execute(
            "INSERT INTO runs (id, incident_id, status, model, next_node) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
            (run["id"], run["incident_id"], run["status"], run["model"], run.get("next_node")),
        )

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self.pool.connection() as conn:
            return _row(conn.execute("SELECT * FROM runs WHERE id = %s", (run_id,)).fetchone())

    def runs_for(self, incident_id: str) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM runs WHERE incident_id = %s ORDER BY started_at", (incident_id,)
            ).fetchall()
            return [_row(r) for r in rows]  # type: ignore[misc]

    def stale_runs(
        self, older_than_s: float, max_age_s: float | None = None
    ) -> list[dict[str, Any]]:
        """Runs nobody seems to drive: not at the end and without a checkpoint for a while
        (``mitigated`` included: the communicator comes after it), or waiting although their
        approval was decided a while ago or was asked for more than ``max_age_s`` ago."""
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT r.* FROM runs r WHERE r.next_node <> '__end__' AND ("
                " (r.status <> 'awaiting_approval'"
                "  AND r.updated_at < now() - make_interval(secs => %(s)s))"
                " OR (r.status = 'awaiting_approval' AND ("
                "  r.updated_at < now() - make_interval(secs => %(max)s)"
                "  OR EXISTS (SELECT 1 FROM approvals a WHERE a.run_id = r.id)"
                "  AND NOT EXISTS (SELECT 1 FROM approvals a WHERE a.run_id = r.id AND"
                "   (a.status = 'pending' OR a.decided_at >= now() - make_interval(secs => %(s)s)))"
                " ))) ORDER BY r.updated_at LIMIT %(n)s",
                {"s": older_than_s, "max": max_age_s, "n": RECOVERY_BATCH},
            ).fetchall()
            return [_row(r) for r in rows]  # type: ignore[misc]

    def claim_run(self, run_id: str, fence: int) -> None:
        """The holder of a new fencing token takes the run: older tokens are refused from now on."""
        with self.pool.connection() as conn, conn.transaction():
            self._check_fence(conn, run_id, fence)

    @staticmethod
    def _check_fence(conn: Any, run_id: str, fence: int) -> None:
        cur = conn.execute(
            "UPDATE runs SET fence = %s WHERE id = %s AND fence <= %s", (fence, run_id, fence)
        )
        if cur.rowcount != 1:
            raise StaleFenceError(f"run {run_id}: fencing token {fence} is stale")

    def save_checkpoint(
        self,
        run_id: str,
        seq: int,
        node: str,
        state: dict[str, Any],
        next_node: str | None,
        fence: int | None,
        step: dict[str, Any],
    ) -> None:
        status = state["status"]
        with self.pool.connection() as conn, conn.transaction():
            if fence is not None:
                self._check_fence(conn, run_id, fence)
            cur = conn.execute(
                "INSERT INTO checkpoints (run_id, seq, node, next_node, state, fence) "
                "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                (run_id, seq, node, next_node, Json(state), fence),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"run {run_id} already has checkpoint {seq}")
            conn.execute(
                "INSERT INTO steps (run_id, seq, node, status, next_node, interrupted, "
                "duration_ms, detail) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    run_id,
                    seq,
                    node,
                    step["status"],
                    step["next_node"],
                    step.get("interrupted"),
                    step["duration_ms"],
                    Json(_step_detail(state, node)),
                ),
            )
            conn.execute(
                "UPDATE runs SET status = %s, last_seq = %s, next_node = %s, updated_at = now(),"
                " finished_at = CASE WHEN %s THEN coalesce(finished_at, now()) END WHERE id = %s",
                (status, seq, next_node, status in TERMINAL_STATUSES, run_id),
            )
            self._update_incident(conn, state["incident_id"], _incident_fields(state))

    def latest_checkpoint(self, run_id: str) -> Checkpoint | None:
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT * FROM checkpoints WHERE run_id = %s ORDER BY seq DESC LIMIT 1", (run_id,)
            ).fetchone()
        if not row:
            return None
        return Checkpoint(
            run_id,
            row["seq"],
            row["node"],
            row["next_node"],
            row["state"],
            row["created_at"].timestamp(),
        )

    def checkpoints(self, run_id: str) -> list[Checkpoint]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM checkpoints WHERE run_id = %s ORDER BY seq", (run_id,)
            ).fetchall()
        return [
            Checkpoint(
                run_id, r["seq"], r["node"], r["next_node"], r["state"], r["created_at"].timestamp()
            )
            for r in rows
        ]

    def steps(self, run_id: str, after_seq: int = 0) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM steps WHERE run_id = %s AND seq > %s ORDER BY seq",
                (run_id, after_seq),
            ).fetchall()
            return [_row(r) for r in rows]  # type: ignore[misc]

    def record_tool_call(self, run_id: str, call: dict[str, Any]) -> None:
        with self.pool.connection() as conn, conn.transaction():
            conn.execute(
                "INSERT INTO tool_calls (run_id, incident_id, agent, tool, args, outcome, reason,"
                " evidence_id, latency_ms, sim_minute) VALUES (%s, %s, %s, %s, %s, %s, %s, %s,"
                " %s, %s)",
                (
                    run_id,
                    call["incident_id"],
                    call["agent"],
                    call["tool"],
                    Json(call["args"]),
                    call["outcome"],
                    call.get("reason"),
                    call.get("evidence_id"),
                    call["latency_ms"],
                    call["sim_minute"],
                ),
            )

    def tool_calls(self, run_id: str) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM tool_calls WHERE run_id = %s ORDER BY id", (run_id,)
            ).fetchall()
            return [_row(r) for r in rows]  # type: ignore[misc]

    # approvals and actions ----------------------------------------------------------------------

    def create_approval(
        self, approval: dict[str, Any], audit: dict[str, Any] | None = None
    ) -> None:
        try:
            with self.pool.connection() as conn, conn.transaction():
                conn.execute(
                    "INSERT INTO approvals (id, incident_id, run_id, action, risk, "
                    "reasons, announced_at) VALUES (%s, %s, %s, %s, %s, %s, NULL)",
                    (
                        approval["id"],
                        approval["incident_id"],
                        approval["run_id"],
                        Json(approval["action"]),
                        approval["risk"],
                        Json(approval.get("reasons", [])),
                    ),
                )
                if audit:
                    self._append_audit(conn, audit)
        except UniqueViolation as exc:
            raise ConflictError(
                f"incident {approval['incident_id']} has a pending approval"
            ) from exc

    def get_approval(self, approval_id: str) -> dict[str, Any] | None:
        with self.pool.connection() as conn:
            return _row(
                conn.execute("SELECT * FROM approvals WHERE id = %s", (approval_id,)).fetchone()
            )

    def pending_approval(self, incident_id: str) -> dict[str, Any] | None:
        with self.pool.connection() as conn:
            return _row(
                conn.execute(
                    "SELECT * FROM approvals WHERE incident_id = %s AND status = 'pending'",
                    (incident_id,),
                ).fetchone()
            )

    def decide_approval(
        self,
        approval_id: str,
        status: str,
        approver: str,
        reason: str,
        audit: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self.pool.connection() as conn, conn.transaction():
            row = conn.execute(
                "UPDATE approvals SET status = %s, approver = %s, reason = %s, decided_at = now() "
                "WHERE id = %s AND status = 'pending' RETURNING *",
                (status, approver, reason, approval_id),
            ).fetchone()
            if row is None:
                existing = conn.execute(
                    "SELECT status FROM approvals WHERE id = %s", (approval_id,)
                ).fetchone()
                if existing is None:
                    raise KeyError(approval_id)
                raise ConflictError(f"approval {approval_id} is already {existing['status']}")
            if audit:
                self._append_audit(conn, audit)
            return _row(row)  # type: ignore[return-value]

    def mark_approval_announced(self, approval_id: str) -> None:
        with self.pool.connection() as conn:
            conn.execute("UPDATE approvals SET announced_at = now() WHERE id = %s", (approval_id,))

    def unannounced_approvals(self, older_than_s: float) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM approvals WHERE announced_at IS NULL "
                "AND requested_at < now() - make_interval(secs => %s) "
                "ORDER BY requested_at LIMIT %s",
                (older_than_s, RECOVERY_BATCH),
            )
            return [_row(r) for r in rows.fetchall()]  # type: ignore[misc]

    def action_record(self, key: str) -> dict[str, Any] | None:
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT * FROM actions WHERE idempotency_key = %s", (key,)
            ).fetchone()
        if not row:
            return None
        return _row(row)

    def begin_action(self, key: str, record: dict[str, Any], fence: int | None) -> bool:
        """Claim the key for one execution; False if it was claimed before."""
        with self.pool.connection() as conn, conn.transaction():
            if fence is not None:
                self._check_fence(conn, record["run_id"], fence)
            cur = conn.execute(
                "INSERT INTO actions (idempotency_key, incident_id, run_id, action, outcome, "
                "message, sim_minute, announced_at) "
                "VALUES (%s, %s, %s, %s, 'started', 'started', %s, NULL) "
                "ON CONFLICT (idempotency_key) DO NOTHING",
                (
                    key,
                    record["incident_id"],
                    record["run_id"],
                    Json(record["action"]),
                    record["sim_minute"],
                ),
            )
            return cur.rowcount == 1

    def finish_action(
        self, key: str, outcome: str, message: str, sim_minute: int, audit: dict[str, Any]
    ) -> bool:
        """Store the outcome of a claimed action and its audit entry; False if it has one."""
        with self.pool.connection() as conn, conn.transaction():
            cur = conn.execute(
                "UPDATE actions SET outcome = %s, message = %s, sim_minute = %s, "
                "executed_at = now() WHERE idempotency_key = %s AND outcome = 'started'",
                (outcome, message, sim_minute, key),
            )
            if cur.rowcount != 1:
                return False
            self._append_audit(conn, audit)
            return True

    def mark_action_announced(self, key: str) -> None:
        with self.pool.connection() as conn:
            conn.execute(
                "UPDATE actions SET announced_at = now() WHERE idempotency_key = %s", (key,)
            )

    def unannounced_actions(self, older_than_s: float) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM actions WHERE announced_at IS NULL AND outcome <> 'started' "
                "AND executed_at < now() - make_interval(secs => %s) "
                "ORDER BY executed_at LIMIT %s",
                (older_than_s, RECOVERY_BATCH),
            )
            return [_row(r) for r in rows.fetchall()]  # type: ignore[misc]

    # audit --------------------------------------------------------------------------------------

    def append_audit(self, record: dict[str, Any]) -> dict[str, Any]:
        with self.pool.connection() as conn, conn.transaction():
            return self._append_audit(conn, record)

    @staticmethod
    def _append_audit(conn: Any, record: dict[str, Any]) -> dict[str, Any]:
        head = conn.execute("SELECT seq, hash FROM audit_head WHERE id FOR UPDATE").fetchone()
        ts = conn.execute("SELECT clock_timestamp() AS ts").fetchone()["ts"]
        entry = build_entry(record, head["seq"] + 1, head["hash"], ts)
        conn.execute(
            "INSERT INTO audit_log (seq, ts, incident_id, run_id, actor, kind, name, args, "
            "outcome, reason, prev_hash, hash) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, "
            "%s, %s, %s)",
            (
                entry["seq"],
                ts,
                entry["incident_id"],
                entry["run_id"],
                entry["actor"],
                entry["kind"],
                entry["name"],
                json.dumps(entry["args"], sort_keys=True),
                entry["outcome"],
                entry["reason"],
                entry["prev_hash"],
                entry["hash"],
            ),
        )
        conn.execute(
            "UPDATE audit_head SET seq = %s, hash = %s WHERE id", (entry["seq"], entry["hash"])
        )
        return entry

    def audit_entries(
        self, incident_id: str | None = None, after_seq: int = 0, limit: int | None = None
    ) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            if incident_id:
                rows = conn.execute(
                    "SELECT * FROM audit_log WHERE incident_id = %s AND seq > %s "
                    "ORDER BY seq LIMIT %s",
                    (incident_id, after_seq, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM audit_log WHERE seq > %s ORDER BY seq LIMIT %s",
                    (after_seq, limit),
                ).fetchall()
        out = []
        for r in rows:
            entry = dict(r)
            entry["ts"] = format_ts(entry["ts"])
            entry["prev_hash"] = entry["prev_hash"].strip()
            entry["hash"] = entry["hash"].strip()
            out.append(entry)
        return out

    def audit_head(self) -> dict[str, Any]:
        with self.pool.connection() as conn:
            row = conn.execute("SELECT seq, hash FROM audit_head WHERE id").fetchone()
        return {"seq": row["seq"], "hash": row["hash"].strip()}


class PgKnowledge:
    """Runbook chunks and incident memory in pgvector; keyword side in Postgres full-text search,
    vector side as an HNSW nearest neighbour query, fused with the same RRF as in memory."""

    backend = "postgres"

    def __init__(self, store: PgStore, embedder: Embedder, candidates: int = 20) -> None:
        self.pool = store.pool
        self.embedder = embedder
        self.candidates = candidates

    def ensure_indexed(self, runbooks: list[Doc], history: list[Doc]) -> None:
        """Make the index match the files of this version and its embedder. The API and the
        worker call it at start; with nothing to do it only reads. If the embeddings provider is
        down, an index that exists is kept as it is."""
        try:
            if not self._runbooks_current(runbooks):
                self.index_runbooks(runbooks)
            if not self._history_current(history):
                self.index_history(history)
            self._reembed_memory()
        except LLMError as exc:
            if self.counts()["runbook_chunks"] == 0:
                raise
            log.warning("the knowledge index was not updated: %s", exc)

    def _runbooks_current(self, docs: list[Doc]) -> bool:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT chunk_id, runbook_id, title, section, fault_type, body, embedder "
                "FROM runbook_chunks"
            ).fetchall()
        wanted = {
            (
                d.id,
                d.meta.get("runbook_id"),
                d.title,
                d.meta.get("section", ""),
                d.meta.get("fault_type"),
                d.text,
                self.embedder.name,
            )
            for d in docs
        }
        return {tuple(r.values()) for r in rows} == wanted

    def _history_current(self, docs: list[Doc]) -> bool:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT incident_id, title, service, fault_type, root_cause, resolution, body, "
                "embedder FROM incident_memory WHERE source = 'history'"
            ).fetchall()
        wanted = {
            (
                d.id,
                d.title,
                d.meta.get("service"),
                d.meta.get("fault_type"),
                d.meta.get("root_cause", ""),
                d.meta.get("resolution", ""),
                d.text,
                self.embedder.name,
            )
            for d in docs
        }
        return wanted <= {tuple(r.values()) for r in rows}

    def _reembed_memory(self) -> None:
        """Incidents remembered under another embedder: their vectors mean nothing to this one."""
        while True:
            with self.pool.connection() as conn:
                rows = conn.execute(
                    "SELECT incident_id, title, body FROM incident_memory WHERE embedder <> %s "
                    "ORDER BY incident_id LIMIT 100",
                    (self.embedder.name,),
                ).fetchall()
            if not rows:
                return
            vectors = self.embedder.embed([f"{r['title']}\n{r['body']}" for r in rows])
            with self.pool.connection() as conn, conn.transaction():
                for row, vec in zip(rows, vectors, strict=True):
                    conn.execute(
                        "UPDATE incident_memory SET embedder = %s, embedding = %s::vector "
                        "WHERE incident_id = %s",
                        (self.embedder.name, vector_literal(vec), row["incident_id"]),
                    )

    @staticmethod
    def _lock_index(conn: Any) -> None:
        """One writer of the index at a time, until the transaction ends."""
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtext('agentops-knowledge:' || current_schema()))"
        )

    def index_runbooks(self, docs: list[Doc]) -> int:
        vectors = self.embedder.embed([f"{d.title}\n{d.text}" for d in docs])
        with self.pool.connection() as conn, conn.transaction():
            self._lock_index(conn)
            conn.execute("DELETE FROM runbook_chunks")
            for doc, vec in zip(docs, vectors, strict=True):
                conn.execute(
                    "INSERT INTO runbook_chunks (chunk_id, runbook_id, title, section, fault_type,"
                    " body, embedder, embedding) VALUES (%s, %s, %s, %s, %s, %s, %s, %s::vector)",
                    (
                        doc.id,
                        doc.meta.get("runbook_id"),
                        doc.title,
                        doc.meta.get("section", ""),
                        doc.meta.get("fault_type"),
                        doc.text,
                        self.embedder.name,
                        vector_literal(vec),
                    ),
                )
        return len(docs)

    def index_history(self, docs: list[Doc], source: str = "history") -> int:
        vectors = self.embedder.embed([f"{d.title}\n{d.text}" for d in docs])
        with self.pool.connection() as conn, conn.transaction():
            self._lock_index(conn)
            for doc, vec in zip(docs, vectors, strict=True):
                conn.execute(
                    "INSERT INTO incident_memory (incident_id, title, service, fault_type, "
                    "root_cause, resolution, body, source, embedder, embedding) VALUES (%s, %s, "
                    "%s, %s, %s, %s, %s, %s, %s, %s::vector) ON CONFLICT (incident_id) DO UPDATE "
                    "SET title = EXCLUDED.title, service = EXCLUDED.service, "
                    "fault_type = EXCLUDED.fault_type, root_cause = EXCLUDED.root_cause, "
                    "resolution = EXCLUDED.resolution, body = EXCLUDED.body, "
                    "embedder = EXCLUDED.embedder, embedding = EXCLUDED.embedding",
                    (
                        doc.id,
                        doc.title,
                        doc.meta.get("service"),
                        doc.meta.get("fault_type"),
                        doc.meta.get("root_cause", ""),
                        doc.meta.get("resolution", ""),
                        doc.text,
                        source,
                        self.embedder.name,
                        vector_literal(vec),
                    ),
                )
        return len(docs)

    def remember(self, item: dict[str, Any]) -> None:
        from ..rag.corpus import history_doc

        self.index_history([history_doc(item)], source="resolved_run")

    def _hybrid(self, table: str, key: str, query: str, k: int) -> list[tuple[dict, float, dict]]:
        terms = [
            t
            for t in "".join(c if c.isalnum() else " " for c in query.lower()).split()
            if len(t) > 1
        ]
        tsquery = " | ".join(terms) if terms else "nothing"
        qvec = vector_literal(self.embedder.embed([query])[0])
        ident = sql.Identifier(table)
        with self.pool.connection() as conn:
            conn.execute("SET hnsw.ef_search = 100")
            kw = conn.execute(
                sql.SQL(
                    "SELECT {key} AS id FROM {t} WHERE tsv @@ to_tsquery('english', %s) "
                    "ORDER BY ts_rank_cd(tsv, to_tsquery('english', %s), 1) DESC, {key} LIMIT %s"
                ).format(key=sql.Identifier(key), t=ident),
                (tsquery, tsquery, self.candidates),
            )
            keyword = [r["id"] for r in kw.fetchall()]
            vr = conn.execute(
                sql.SQL(
                    "SELECT {key} AS id FROM {t} ORDER BY embedding <=> %s::vector LIMIT %s"
                ).format(key=sql.Identifier(key), t=ident),
                (qvec, self.candidates),
            )
            vector = [r["id"] for r in vr.fetchall()]
            fused = rrf({"keyword": keyword, "vector": vector})[:k]
            ids = [d for d, _, _ in fused]
            rows = conn.execute(
                sql.SQL("SELECT * FROM {t} WHERE {key} = ANY(%s)").format(
                    key=sql.Identifier(key), t=ident
                ),
                (ids,),
            ).fetchall()
        by_id = {r[key]: r for r in rows}
        return [(by_id[d], s, r) for d, s, r in fused if d in by_id]

    def search_runbooks(self, query: str, k: int = 3) -> list[dict[str, Any]]:
        out = []
        for row, score, ranks in self._hybrid("runbook_chunks", "chunk_id", query, k):
            doc = Doc(
                row["chunk_id"],
                row["title"],
                row["body"],
                {
                    "runbook_id": row["runbook_id"],
                    "section": row["section"],
                    "fault_type": row["fault_type"],
                },
            )
            out.append(runbook_hit(doc, score, ranks))
        return out

    def find_similar_incidents(self, query: str, k: int = 3) -> list[dict[str, Any]]:
        out = []
        for row, score, ranks in self._hybrid("incident_memory", "incident_id", query, k):
            doc = Doc(
                row["incident_id"],
                row["title"],
                row["body"],
                {
                    "service": row["service"],
                    "fault_type": row["fault_type"],
                    "root_cause": row["root_cause"],
                    "resolution": row["resolution"],
                },
            )
            out.append(incident_hit(doc, score, ranks))
        return out

    def counts(self) -> dict[str, int]:
        with self.pool.connection() as conn:
            rb = conn.execute("SELECT count(*) AS n FROM runbook_chunks").fetchone()["n"]
            im = conn.execute("SELECT count(*) AS n FROM incident_memory").fetchone()["n"]
        return {"runbook_chunks": rb, "incident_memory": im}


def utc_now() -> datetime:
    return datetime.now(UTC)
