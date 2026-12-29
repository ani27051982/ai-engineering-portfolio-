# PostgreSQL (pgvector) store: the system of record for document versions, chunks and vectors,
# the audit log with its transactional outbox, and the per-document statistics read model; plus
# PgIndex, which runs the lexical side as full-text search and the dense side as pgvector KNN.
#
# Author: Animesh Kumar Dubey

"""Postgres implementation of ``regrag.store.Store``.

Connections come from a ``psycopg_pool.ConnectionPool``; every connection sets the search path
to ``DB_SCHEMA`` and registers the pgvector type. Writes that must agree run in one transaction:
the audit row and its outbox row, a document and its chunks, a stats update and the event id
that makes it idempotent.
"""

from __future__ import annotations

import logging
import zlib
from datetime import date
from typing import Any

import numpy as np
import psycopg
from pgvector.psycopg import register_vector
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from .config import ConfigError
from .corpus import Document, in_force, parse_document
from .migrate import check_schema_name, migrate, set_search_path
from .retrieval import InMemoryIndex, StaleIndexError
from .store import EmbedderMismatchError, OutboxEvent, doc_stat_deltas
from .text import tokenize

log = logging.getLogger("regrag.pgstore")
VECTOR_DIM = 384  # the vector(384) column of migration 001
POOL_TIMEOUT_S = 3.0  # how long a request waits for a connection when the database is away
STATEMENT_TIMEOUT_MS = 30_000
# A host that vanishes without closing its connections is noticed after seconds, not hours.
# A setting in DATABASE_URL wins over these.
_CONNECT_DEFAULTS = {"connect_timeout": 5, "keepalives_idle": 10, "keepalives_interval": 5,
                     "keepalives_count": 3, "tcp_user_timeout": 10_000}


class PgStore:
    kind = "postgres"

    def __init__(self, settings) -> None:
        if settings.embedding_dim != VECTOR_DIM:
            raise ConfigError(f"the Postgres schema stores vector({VECTOR_DIM}); set EMBEDDING_DIM={VECTOR_DIM}")
        self.schema = check_schema_name(settings.db_schema)
        self.settings = settings
        if settings.db_auto_migrate:
            applied = migrate(settings.database_url, self.schema)
            if applied:
                log.info("migrations applied", extra={"fields": {"applied": [f"{m.version:03d}_{m.name}"
                                                                            for m in applied]}})
        given = psycopg.conninfo.conninfo_to_dict(settings.database_url)
        self.pool = ConnectionPool(settings.database_url, min_size=settings.db_pool_min,
                                   max_size=settings.db_pool_max, configure=self._configure, open=True,
                                   name="regrag", timeout=POOL_TIMEOUT_S,
                                   check=ConnectionPool.check_connection,
                                   kwargs={k: v for k, v in _CONNECT_DEFAULTS.items() if k not in given})
        self.pool.wait(timeout=30)

    def _configure(self, conn: psycopg.Connection) -> None:
        register_vector(conn)
        set_search_path(conn, self.schema)
        conn.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")
        conn.commit()

    def close(self) -> None:
        self.pool.close()

    def ping(self) -> bool:
        try:
            with self.pool.connection(timeout=2) as conn:
                conn.execute("SELECT 1")
            return True
        except Exception:  # noqa: BLE001
            return False

    # ---- corpus -------------------------------------------------------------------------

    @staticmethod
    def _insert_doc(cur, doc: Document, body: str, vectors: dict[str, np.ndarray]) -> None:
        cur.execute(
            "INSERT INTO documents (doc_key, doc_id, version, title, effective_date, owner, supersedes,"
            " source, sha256, body) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (doc.key, doc.doc_id, doc.version, doc.title, doc.effective_date, doc.owner, doc.supersedes,
             doc.source, doc.sha256, body))
        cur.executemany(
            "INSERT INTO chunks (chunk_id, doc_key, doc_id, version, section, n, heading, text,"
            " effective_date, terms, embedding) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [(c.chunk_id, doc.key, c.doc_id, c.version, c.section, c.n, c.heading, c.text, c.effective_date,
              " ".join(tokenize(c.index_text)), np.asarray(vectors[c.chunk_id], dtype=np.float32))
             for c in doc.chunks])

    @staticmethod
    def _outbox(cur, events) -> None:
        if events:
            cur.executemany("INSERT INTO outbox (topic, key, payload, headers) VALUES (%s, %s, %s, %s)",
                            [(t, k, Jsonb(p), Jsonb(h)) for t, k, p, h in events])

    def _lock_corpus(self, cur) -> None:
        # two replicas seeding an empty database at once would otherwise collide on primary keys
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (zlib.crc32(f"regrag-corpus:{self.schema}".encode()),))

    @staticmethod
    def _touch_corpus(cur, embedder: str) -> None:
        # clock_timestamp(), not now(): now() is the transaction's start, so a writer that waited
        # for the lock would set an older time than the writer before it
        cur.execute("UPDATE corpus_state SET embedder = %s, updated_at = clock_timestamp() WHERE id = 1", (embedder,))

    def replace_corpus(self, docs, vectors, embedder, events, expected) -> bool:
        with self.pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            self._lock_corpus(cur)
            if self._revision(cur) != expected:
                return False
            cur.execute("DELETE FROM documents")
            for d in docs:
                self._insert_doc(cur, d, d.body, vectors)
            self._touch_corpus(cur, embedder)
            self._outbox(cur, list(events.values()))
            return True

    def upsert_documents(self, docs, vectors, embedder, events) -> list[str]:
        with self.pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            self._lock_corpus(cur)
            stored = dict(cur.execute("SELECT doc_key, sha256 FROM documents").fetchall())
            changed = [d for d in docs if stored.get(d.key) != d.sha256]
            if not changed:
                return []
            made_by = cur.execute("SELECT embedder FROM corpus_state WHERE id = 1").fetchone()[0]
            if stored and made_by != embedder:
                raise EmbedderMismatchError(made_by or "none", embedder)
            for d in changed:
                if d.key in stored:
                    cur.execute("DELETE FROM documents WHERE doc_key = %s", (d.key,))
                self._insert_doc(cur, d, d.body, vectors)
            self._touch_corpus(cur, embedder)
            self._outbox(cur, [events[d.key] for d in changed if d.key in events])
            return [d.key for d in changed]

    @staticmethod
    def _revision(cur) -> str:
        return cur.execute("SELECT updated_at::text FROM corpus_state WHERE id = 1").fetchone()[0]

    def corpus_revision(self) -> str:
        # every corpus write moves updated_at, under the lock and in its own transaction
        with self.pool.connection() as conn:
            return self._revision(conn)

    def load_documents(self):
        s = self.settings
        with self.pool.connection() as conn, conn.transaction():
            # one snapshot for the three reads, so a write in between cannot split them
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            rows = conn.execute("SELECT body, source FROM documents ORDER BY doc_key").fetchall()
            vec_rows = conn.execute("SELECT chunk_id, embedding FROM chunks").fetchall()
            embedder = conn.execute("SELECT embedder FROM corpus_state WHERE id = 1").fetchone()[0]
        docs = []
        for body, source in rows:
            d = parse_document(body, source, max_words=s.chunk_max_words, overlap_sentences=s.chunk_overlap_sentences)
            docs.append(d)
        vectors = {cid: _as_array(v) for cid, v in vec_rows}
        # a chunking setting changed since ingestion: the stored chunk ids no longer match
        if {c.chunk_id for d in docs for c in d.chunks} != set(vectors):
            return docs, {}, None
        return docs, vectors, embedder

    # ---- audit and outbox ---------------------------------------------------------------

    def record_answer(self, audit, event) -> None:
        with self.pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(
                "INSERT INTO audit_log (request_id, created_at, question, question_sha256, as_of, mode, refused,"
                " refusal_reason, answer, latency_ms, record) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                " ON CONFLICT (request_id) DO NOTHING",
                (audit["request_id"], audit["created_at"], audit["question"], audit["question_sha256"],
                 date.fromisoformat(audit["as_of"]), audit["mode"], audit["refused"], audit["refusal_reason"],
                 audit["answer"], audit["latency_ms"], Jsonb(audit)))
            if event is not None and cur.rowcount == 1:
                self._outbox(cur, [event])

    def get_audit(self, request_id):
        with self.pool.connection() as conn:
            row = conn.execute("SELECT record FROM audit_log WHERE request_id = %s", (request_id,)).fetchone()
        return row[0] if row else None

    def recent_audit(self, limit=50):
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT record FROM audit_log ORDER BY created_at DESC LIMIT %s", (limit,)).fetchall()
        return [r[0] for r in rows]

    def fetch_outbox(self, limit):
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT id, topic, key, payload, headers, created_at FROM outbox"
                                " WHERE published_at IS NULL ORDER BY id LIMIT %s", (limit,)).fetchall()
        return [OutboxEvent(*r) for r in rows]

    def mark_published(self, ids) -> None:
        if not ids:
            return
        with self.pool.connection() as conn, conn.transaction():
            conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", (list(ids),))

    def outbox_pending(self) -> int:
        with self.pool.connection() as conn:
            return conn.execute("SELECT count(*) FROM outbox WHERE published_at IS NULL").fetchone()[0]

    # ---- statistics read model ----------------------------------------------------------

    def apply_answer_event(self, event_id, payload) -> bool:
        deltas, reason = doc_stat_deltas(payload)
        with self.pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute("INSERT INTO processed_events (event_id) VALUES (%s) ON CONFLICT DO NOTHING", (event_id,))
            if cur.rowcount == 0:
                return False
            for doc, d in sorted(deltas.items()):
                cur.execute(
                    "INSERT INTO document_stats (doc_id, answers_citing, retrieved_top1, refusals_top1)"
                    " VALUES (%s, %s, %s, %s) ON CONFLICT (doc_id) DO UPDATE SET"
                    " answers_citing = document_stats.answers_citing + EXCLUDED.answers_citing,"
                    " retrieved_top1 = document_stats.retrieved_top1 + EXCLUDED.retrieved_top1,"
                    " refusals_top1 = document_stats.refusals_top1 + EXCLUDED.refusals_top1, updated_at = now()",
                    (doc, d["answers_citing"], d["retrieved_top1"], d["refusals_top1"]))
            if reason:
                cur.execute("INSERT INTO refusal_stats (reason, refusals) VALUES (%s, 1) ON CONFLICT (reason)"
                            " DO UPDATE SET refusals = refusal_stats.refusals + 1", (reason,))
            return True

    def doc_stats(self):
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT doc_id, answers_citing, retrieved_top1, refusals_top1 FROM document_stats"
                                " ORDER BY doc_id").fetchall()
        return [{"doc_id": r[0], "answers_citing": r[1], "retrieved_top1": r[2], "refusals_top1": r[3]} for r in rows]

    def refusal_stats(self) -> dict[str, int]:
        with self.pool.connection() as conn:
            return dict(conn.execute("SELECT reason, refusals FROM refusal_stats ORDER BY reason").fetchall())


def _as_array(value) -> np.ndarray:
    """pgvector returns a Vector object (or a numpy array in older versions)."""
    if hasattr(value, "to_numpy"):
        value = value.to_numpy()
    return np.asarray(value, dtype=np.float32)


def to_tsquery_any(terms: list[str]) -> str | None:
    """OR of the tokenizer's terms. Tokens are [a-z0-9]+, so nothing needs escaping."""
    unique = list(dict.fromkeys(terms))
    return " | ".join(unique) if unique else None


class PgIndex(InMemoryIndex):
    """Lexical ranking with ``ts_rank_cd`` over the stored terms and dense ranking with the
    pgvector HNSW index, both in SQL and restricted to the versions in force; fusion, the
    evidence gate and the generator stay in Python. BM25 idf for the gate still comes from the
    in-process view, so refusals do not depend on the backend."""

    backend = "postgres"

    def __init__(self, docs, embedder, *, store: PgStore, **kwargs: Any) -> None:
        super().__init__(docs, embedder, **kwargs)
        self.store = store
        self.drop_unknown = False  # set on a copy when a reload did not help: rank only what is loaded

    def _keys(self, as_of: date) -> list[str]:
        return sorted(in_force(self.docs, as_of))

    def _known(self, ranking: list[tuple[str, float]]) -> list[tuple[str, float]]:
        """The tables may already hold chunks of a version that another replica re-published;
        their text is not in this process yet."""
        if any(cid not in self.chunks for cid, _ in ranking):
            if not self.drop_unknown:
                raise StaleIndexError("the database holds chunks this process has not loaded")
            return [(cid, score) for cid, score in ranking if cid in self.chunks]
        return ranking

    def lexical_ranking(self, query: str, as_of: date, limit: int) -> list[tuple[str, float]]:
        tsq = to_tsquery_any(tokenize(query))
        if tsq is None:
            return []
        with self.store.pool.connection() as conn:
            rows = conn.execute(
                "SELECT chunk_id, ts_rank_cd(tsv, q) AS score FROM chunks, to_tsquery('simple', %s) q"
                " WHERE doc_key = ANY(%s) AND tsv @@ q ORDER BY score DESC, chunk_id LIMIT %s",
                (tsq, self._keys(as_of), limit)).fetchall()
        return self._known([(cid, float(score)) for cid, score in rows])

    def dense_ranking(self, qvec: np.ndarray, as_of: date, limit: int) -> list[tuple[str, float]]:
        vec = np.asarray(qvec, dtype=np.float32)
        with self.store.pool.connection() as conn, conn.transaction():
            conn.execute(f"SET LOCAL hnsw.ef_search = {int(self.store.settings.hnsw_ef_search)}")
            rows = conn.execute(
                "SELECT chunk_id, 1 - (embedding <=> %s) AS score FROM chunks WHERE doc_key = ANY(%s)"
                " ORDER BY embedding <=> %s LIMIT %s", (vec, self._keys(as_of), vec, limit)).fetchall()
        out = [(cid, float(score)) for cid, score in rows if score > 0]
        # the index orders by distance only; apply the shared tie break (chunk id) afterwards
        out.sort(key=lambda x: (-round(x[1], 9), x[0]))
        return self._known(out)
