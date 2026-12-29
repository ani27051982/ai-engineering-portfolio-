# Author: Animesh Kumar Dubey

"""PostgreSQL implementations: the schema index on pgvector and the application store.

The schema index runs the same two searches as the in-memory one, in SQL: a full-text
match over a generated ``tsvector`` (ts_rank_cd over an OR of the question's terms) and
an HNSW cosine search on the embedding, fused with the same reciprocal rank fusion.

Writes from the Kafka workers are idempotent: ``query_log`` and ``feedback`` are keyed by
the event id (ON CONFLICT DO NOTHING), so a replayed record changes nothing. Approving an
example candidate and indexing it into ``schema_docs`` happen in one transaction.
"""

from __future__ import annotations

from collections import Counter
from typing import Any

import psycopg
from pgvector.psycopg import register_vector
from psycopg.types.json import Jsonb

from ..migrate import check_schema_name, set_search_path
from ..pgpool import Pool
from ..retrieval import Hit, SchemaDoc, rrf_fuse
from ..text import tokenize
from .base import Candidate, EvalRun, FeedbackResult, QueryLogEntry


def _setup(schema: str):
    def setup(conn: psycopg.Connection) -> None:
        set_search_path(conn, schema)
        register_vector(conn)
        conn.execute("SET statement_timeout = '30s'")

    return setup


def _doc(row: tuple) -> SchemaDoc:
    doc_id, kind, title, content, tables, payload = row
    return SchemaDoc(doc_id, kind, title, content, tuple(tables or ()), dict(payload or {}))


class PostgresSchemaIndex:
    backend = "postgres"

    def __init__(self, conninfo: str, schema: str = "public", pool_size: int = 4, pool: Pool | None = None) -> None:
        self.schema = check_schema_name(schema)
        self.pool = pool or Pool(conninfo, pool_size, _setup(self.schema))
        self.embedder = ""
        with self.pool.connection() as conn:
            row = conn.execute("SELECT embedder FROM schema_docs LIMIT 1").fetchone()
            self.embedder = row[0] if row else ""

    def _insert(
        self, conn: psycopg.Connection, docs: list[SchemaDoc], vectors: list[list[float]], embedder: str
    ) -> None:
        import numpy as np

        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO schema_docs (doc_id, kind, title, content, tables, payload, embedding, embedder)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (doc_id) DO UPDATE SET kind = EXCLUDED.kind, title = EXCLUDED.title,
                    content = EXCLUDED.content, tables = EXCLUDED.tables, payload = EXCLUDED.payload,
                    embedding = EXCLUDED.embedding, embedder = EXCLUDED.embedder, updated_at = now()
                """,
                [
                    (
                        d.doc_id,
                        d.kind,
                        d.title,
                        d.content,
                        list(d.tables),
                        Jsonb(d.payload),
                        np.asarray(v, dtype=np.float32),
                        embedder,
                    )
                    for d, v in zip(docs, vectors, strict=True)
                ],
            )

    def replace(self, docs: list[SchemaDoc], vectors: list[list[float]], embedder: str) -> None:
        """Replace every curated document; examples approved from feedback are kept."""
        with self.pool.connection() as conn, conn.transaction():
            conn.execute("LOCK TABLE schema_docs IN SHARE ROW EXCLUSIVE MODE")
            conn.execute("DELETE FROM schema_docs WHERE NOT (kind = 'example' AND payload->>'source' = 'feedback')")
            self._insert(conn, docs, vectors, embedder)
            conn.execute("UPDATE schema_docs SET embedder = %s WHERE embedder <> %s", (embedder, embedder))
        self.embedder = embedder

    def add(self, docs: list[SchemaDoc], vectors: list[list[float]]) -> None:
        with self.pool.connection() as conn, conn.transaction():
            self._insert(conn, docs, vectors, self.embedder or "unknown")

    def docs(self) -> list[SchemaDoc]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT doc_id, kind, title, content, tables, payload FROM schema_docs ORDER BY doc_id"
            ).fetchall()
        return [_doc(r) for r in rows]

    def counts(self) -> dict[str, int]:
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT kind, count(*) FROM schema_docs GROUP BY kind").fetchall()
        return dict(Counter({k: int(n) for k, n in rows}))

    def search(self, question: str, query_vector: list[float], k: int = 24) -> list[Hit]:
        import numpy as np

        terms = sorted({t for t in tokenize(question) if t.isalnum()})
        with self.pool.connection() as conn:
            keyword: list[str] = []
            if terms:
                tsquery = " | ".join(terms)
                rows = conn.execute(
                    """
                    SELECT doc_id FROM schema_docs, to_tsquery('english', %s) q
                    WHERE tsv @@ q ORDER BY ts_rank_cd(tsv, q) DESC, doc_id LIMIT %s
                    """,
                    (tsquery, k * 2),
                ).fetchall()
                keyword = [r[0] for r in rows]
            conn.execute("SET hnsw.ef_search = 100")
            rows = conn.execute(
                "SELECT doc_id FROM schema_docs ORDER BY embedding <=> %s, doc_id LIMIT %s",
                (np.asarray(query_vector, dtype=np.float32), k * 2),
            ).fetchall()
            vector = [r[0] for r in rows]
            ids = list(dict.fromkeys(keyword + vector))
            docs = conn.execute(
                "SELECT doc_id, kind, title, content, tables, payload FROM schema_docs WHERE doc_id = ANY(%s)", (ids,)
            ).fetchall()
        by_id = {r[0]: _doc(r) for r in docs}
        return rrf_fuse(keyword, vector, by_id, k)

    def close(self) -> None:
        self.pool.close()


class PostgresAppStore:
    backend = "postgres"

    def __init__(self, conninfo: str, schema: str = "public", pool_size: int = 4, pool: Pool | None = None) -> None:
        self.schema = check_schema_name(schema)
        self.pool = pool or Pool(conninfo, pool_size, _setup(self.schema))

    # -- query log ---------------------------------------------------------------------

    def record_query(self, entry: QueryLogEntry) -> bool:
        with self.pool.connection() as conn:
            cur = conn.execute(
                """
                INSERT INTO query_log (event_id, query_id, user_id, tenant, question, status, sql, executed_sql,
                    tables, row_count, repairs, generator, cache_hit, latency_ms, error, occurred_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (
                    entry.event_id,
                    entry.query_id,
                    entry.user_id,
                    entry.tenant,
                    entry.question,
                    entry.status,
                    entry.sql,
                    entry.executed_sql,
                    entry.tables,
                    entry.row_count,
                    entry.repairs,
                    entry.generator,
                    entry.cache_hit,
                    entry.latency_ms,
                    entry.error,
                    entry.occurred_at,
                ),
            )
            return cur.rowcount == 1

    def history(self, user_id: str | None = None, limit: int = 50, tenant: str | None = None) -> list[QueryLogEntry]:
        conds, params = [], []
        if user_id is not None:
            conds.append("user_id = %s")
            params.append(user_id)
        if tenant is not None:
            conds.append("tenant = %s")
            params.append(tenant)
        where = ("WHERE " + " AND ".join(conds)) if conds else ""
        with self.pool.connection() as conn:
            rows = conn.execute(
                f"""
                SELECT event_id, query_id, user_id, tenant, question, status, sql, executed_sql, tables, row_count,
                       repairs, generator, cache_hit, latency_ms, error, occurred_at
                FROM query_log {where} ORDER BY occurred_at DESC, event_id DESC LIMIT %s
                """,
                (*params, limit),
            ).fetchall()
        return [
            QueryLogEntry(
                r[0],
                r[1],
                r[2],
                r[3],
                r[4],
                r[5],
                r[6],
                r[7],
                list(r[8] or []),
                r[9],
                r[10],
                r[11],
                r[12],
                r[13],
                r[14],
                r[15].isoformat(),
            )
            for r in rows
        ]

    # -- feedback and candidates -----------------------------------------------------

    def record_feedback(self, event: dict[str, Any], validation: str, valid: bool) -> FeedbackResult:
        sql = event.get("corrected_sql") or (event.get("sql") if event["rating"] == "up" else None)
        with self.pool.connection() as conn, conn.transaction():
            cur = conn.execute(
                """
                INSERT INTO feedback (event_id, query_id, user_id, rating, question, sql, corrected_sql, comment,
                                      occurred_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING
                """,
                (
                    event["event_id"],
                    event["query_id"],
                    event["user_id"],
                    event["rating"],
                    event["question"],
                    event.get("sql"),
                    event.get("corrected_sql"),
                    event.get("comment"),
                    event["occurred_at"],
                ),
            )
            if cur.rowcount == 0:
                return FeedbackResult(False)
            if not sql:
                return FeedbackResult(True)
            row = conn.execute(
                """
                INSERT INTO example_candidates (feedback_event_id, question, sql, source, status, validation,
                                                reviewed_by, reviewed_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, CASE WHEN %s THEN NULL ELSE now() END)
                RETURNING candidate_id, feedback_event_id, question, sql, source, status, validation, reviewed_by,
                          reviewed_at, created_at
                """,
                (
                    event["event_id"],
                    event["question"],
                    sql,
                    "correction" if event.get("corrected_sql") else "thumbs_up",
                    "pending" if valid else "rejected",
                    validation,
                    None if valid else "guard",
                    valid,
                ),
            ).fetchone()
        return FeedbackResult(True, _candidate(row))

    def candidates(self, status: str | None = "pending", limit: int = 100) -> list[Candidate]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                """
                SELECT candidate_id, feedback_event_id, question, sql, source, status, validation, reviewed_by,
                       reviewed_at, created_at
                FROM example_candidates WHERE %s::text IS NULL OR status = %s ORDER BY candidate_id LIMIT %s
                """,
                (status, status, limit),
            ).fetchall()
        return [_candidate(r) for r in rows]

    def review(self, candidate_id: int, approve: bool, reviewer: str) -> Candidate:
        with self.pool.connection() as conn, conn.transaction():
            row = conn.execute(
                "SELECT status FROM example_candidates WHERE candidate_id = %s FOR UPDATE", (candidate_id,)
            ).fetchone()
            if row is None:
                raise LookupError(f"no candidate {candidate_id}")
            if row[0] != "pending":
                raise ValueError(f"candidate {candidate_id} is already {row[0]}")
            updated = conn.execute(
                """
                UPDATE example_candidates SET status = %s, reviewed_by = %s, reviewed_at = now()
                WHERE candidate_id = %s
                RETURNING candidate_id, feedback_event_id, question, sql, source, status, validation, reviewed_by,
                          reviewed_at, created_at
                """,
                ("approved" if approve else "rejected", reviewer, candidate_id),
            ).fetchone()
        return _candidate(updated)

    # -- evaluation ------------------------------------------------------------------

    def save_eval_run(self, generator: str, summary: dict[str, Any], report: dict[str, Any]) -> int:
        with self.pool.connection() as conn:
            row = conn.execute(
                "INSERT INTO eval_runs (generator, summary, report) VALUES (%s, %s, %s) RETURNING run_id",
                (generator, Jsonb(summary), Jsonb(report)),
            ).fetchone()
        return int(row[0])

    def latest_eval_run(self) -> EvalRun | None:
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT run_id, generator, summary, report, created_at FROM eval_runs ORDER BY run_id DESC LIMIT 1"
            ).fetchone()
        if row is None:
            return None
        return EvalRun(row[0], row[1], dict(row[2]), dict(row[3]), row[4].isoformat())

    def ping(self) -> bool:
        try:
            with self.pool.connection(timeout=3) as conn:
                conn.execute("SELECT 1")
            return True
        except Exception:
            return False

    def close(self) -> None:
        self.pool.close()


def _candidate(row: tuple) -> Candidate:
    return Candidate(
        candidate_id=int(row[0]),
        feedback_event_id=row[1],
        question=row[2],
        sql=row[3],
        source=row[4],
        status=row[5],
        validation=row[6],
        reviewed_by=row[7],
        reviewed_at=row[8].isoformat() if row[8] else None,
        created_at=row[9].isoformat() if row[9] else "",
    )
