# Author: Animesh Kumar Dubey

"""PostgreSQL (with pgvector) as the system of record.

Same methods as ``MemoryStore``. Every write is one transaction with parameterised SQL. A
checkpoint, its step row, the run row and the incident row are written together, after checking
the run's fencing token with a conditional UPDATE, so a worker whose lock expired cannot write.
The audit chain is appended under the row lock of ``audit_head`` (gapless across workers), and
the database itself refuses updates, deletes and links that do not chain.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import numpy as np
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Json
from psycopg_pool import ConnectionPool

from ..engine.graph import Checkpoint
from ..models import TERMINAL_STATUSES
from ..policy.audit import build_entry, format_ts
from ..rag.knowledge import incident_hit, runbook_hit
from ..rag.retrieval import Doc, Embedder, rrf
from .base import ConflictError, StaleFenceError, _incident_fields, _step_detail
from .migrate import check_schema_name

_INCIDENT_COLUMNS = {"status", "severity", "duplicate_of", "hypothesis", "title"}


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
            conn.commit()

        self.pool = ConnectionPool(
            conninfo,
            min_size=1,
            max_size=pool_max,
            open=True,
            configure=configure,
            kwargs={"row_factory": dict_row},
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

    def create_incident(self, incident: dict[str, Any], alert: dict[str, Any]) -> None:
        with self.pool.connection() as conn, conn.transaction():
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
        with self.pool.connection() as conn, conn.transaction():
            conn.execute(
                "INSERT INTO runs (id, incident_id, status, model, next_node) "
                "VALUES (%s, %s, %s, %s, %s)",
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

    def stale_runs(self, older_than_s: float) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM runs WHERE status = 'running' AND updated_at < "
                "now() - make_interval(secs => %s)",
                (older_than_s,),
            ).fetchall()
            return [_row(r) for r in rows]  # type: ignore[misc]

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
                cur = conn.execute(
                    "UPDATE runs SET fence = %s WHERE id = %s AND fence <= %s",
                    (fence, run_id, fence),
                )
                if cur.rowcount != 1:
                    raise StaleFenceError(f"run {run_id}: fencing token {fence} is stale")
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

    def create_approval(self, approval: dict[str, Any]) -> None:
        from psycopg.errors import UniqueViolation

        try:
            with self.pool.connection() as conn, conn.transaction():
                conn.execute(
                    "INSERT INTO approvals (id, incident_id, run_id, action, risk, "
                    "reasons) VALUES (%s, %s, %s, %s, %s, %s)",
                    (
                        approval["id"],
                        approval["incident_id"],
                        approval["run_id"],
                        Json(approval["action"]),
                        approval["risk"],
                        Json(approval.get("reasons", [])),
                    ),
                )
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
        self, approval_id: str, status: str, approver: str, reason: str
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
            return _row(row)  # type: ignore[return-value]

    def action_record(self, key: str) -> dict[str, Any] | None:
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT * FROM actions WHERE idempotency_key = %s", (key,)
            ).fetchone()
        if not row:
            return None
        return _row(row)

    def record_action(self, key: str, record: dict[str, Any]) -> bool:
        with self.pool.connection() as conn, conn.transaction():
            cur = conn.execute(
                "INSERT INTO actions (idempotency_key, incident_id, run_id, action, outcome, "
                "message, sim_minute) VALUES (%s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (idempotency_key) DO NOTHING",
                (
                    key,
                    record["incident_id"],
                    record["run_id"],
                    Json(record["action"]),
                    record["outcome"],
                    record["message"],
                    record["sim_minute"],
                ),
            )
            return cur.rowcount == 1

    # audit --------------------------------------------------------------------------------------

    def append_audit(self, record: dict[str, Any]) -> dict[str, Any]:
        with self.pool.connection() as conn, conn.transaction():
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

    def audit_entries(self, incident_id: str | None = None) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            if incident_id:
                rows = conn.execute(
                    "SELECT * FROM audit_log WHERE incident_id = %s ORDER BY seq", (incident_id,)
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM audit_log ORDER BY seq").fetchall()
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

    def index_runbooks(self, docs: list[Doc]) -> int:
        vectors = self.embedder.embed([f"{d.title}\n{d.text}" for d in docs])
        with self.pool.connection() as conn, conn.transaction():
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
            for doc, vec in zip(docs, vectors, strict=True):
                conn.execute(
                    "INSERT INTO incident_memory (incident_id, title, service, fault_type, "
                    "root_cause, resolution, body, source, embedder, embedding) VALUES (%s, %s, "
                    "%s, %s, %s, %s, %s, %s, %s, %s::vector) ON CONFLICT (incident_id) DO UPDATE "
                    "SET body = EXCLUDED.body, embedding = EXCLUDED.embedding",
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
