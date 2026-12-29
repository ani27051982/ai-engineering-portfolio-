# Author: Animesh Kumar Dubey

"""PostgreSQL storage (system of record when DATABASE_URL is set).

Same interface as the SQLite ``Store``, plus what only Postgres does here: keyword
search with full-text search (a generated ``tsvector`` with a GIN index, ranked by
``ts_rank_cd``), nearest neighbour search with pgvector (an HNSW index on cosine
distance), document frequencies for the support gate from a GIN indexed ``terms``
array, and the uploads a Kafka worker reads (``upload_blobs``), so the API and the
worker share one database and no folder.

Connections come from a ``psycopg_pool.ConnectionPool``; every statement is
parameterised, and each write is one transaction. DATABASE_URL goes to libpq unchanged, so
the ``?sslmode=require`` that infra/terraform writes for a managed server makes every
connection (pool and migrations) use TLS; ``PgStore.sslmode`` reports the mode asked for.
"""

from __future__ import annotations

import hashlib
import math
import threading
from collections.abc import Iterable
from datetime import datetime
from decimal import Decimal

import numpy as np
import psycopg
from pgvector.psycopg import register_vector
from psycopg.rows import tuple_row
from psycopg_pool import ConnectionPool

from .blobs import BlobCorrupt, BlobError, BlobMissing, _SHA256
from .config import postgres_sslmode
from .ingest import Chunk, ParsedDocument
from .migrate import check_schema_name, connection_timeouts, migrate, set_search_path
from .store import (
    JOB_STATUSES,
    ChunkRow,
    CorpusChanged,
    DocumentRow,
    EmbedderMismatch,
    IngestResult,
    JobRow,
)
from .text import MAX_TOKEN_CHARS, TEXT_VERSION, storable, tokenize, words

_DOC_COLUMNS = (
    "d.id, d.slug, d.title, d.source, d.content_type, d.sha256, d.pages, "
    "(SELECT count(*) FROM chunks c WHERE c.doc_id = d.id), d.created_at"
)
_CHUNK_COLUMNS = "c.id, c.doc_id, d.slug, d.title, c.page, c.start_char, c.end_char, c.text"
_JOB_COLUMNS = ("doc_id, sha256, source, status, attempts, error, correlation_id, "
                "created_at, updated_at")
POOL_TIMEOUT_S = 10.0  # how long a request waits for a connection before it fails
STATEMENT_TIMEOUT_MS = 60_000  # not for a full re-embedding
LOCK_TIMEOUT_MS = 30_000  # shorter, so that waiting for another transaction is told from slow work


def _iso(value: datetime) -> str:
    return value.isoformat(timespec="seconds")


def _doc(row: tuple) -> DocumentRow:
    return DocumentRow(*row[:8], _iso(row[8]))


def _job(row: tuple) -> JobRow:
    return JobRow(*row[:7], _iso(row[7]), _iso(row[8]))


def _as_array(value) -> np.ndarray:
    """pgvector's Vector (pgvector-python 0.4+) or an array, as float32."""
    if hasattr(value, "to_numpy"):
        value = value.to_numpy()
    return np.asarray(value, dtype=np.float32)


def chunk_terms(title: str, text: str) -> list[str]:
    """Distinct terms of a chunk exactly as the in-process BM25 index sees it."""
    return sorted(set(tokenize(f"{title} {text}")))


def tsquery_any(query: str) -> str | None:
    """An OR query over the question's words for to_tsquery('english', ...).

    plainto_tsquery and websearch_to_tsquery AND every word, which makes a natural
    language question match almost nothing; BM25 is a disjunction, so this is too.
    Only letters, digits and the marks inside a word reach the string, so no tsquery
    operator can be injected.
    """
    terms = sorted({w[:MAX_TOKEN_CHARS] for w in words(query)})
    return " | ".join(terms) if terms else None


class PgStore:
    kind = "postgres"

    def __init__(self, conninfo: str, schema: str = "public", *, min_size: int = 1,
                 max_size: int = 5, auto_migrate: bool = True, ef_search: int = 100) -> None:
        self.schema = check_schema_name(schema)
        self.ef_search = ef_search
        self.sslmode = postgres_sslmode(conninfo)
        if auto_migrate:
            migrate(conninfo, self.schema)
        self.pool = ConnectionPool(
            conninfo, min_size=min_size, max_size=max_size, open=True,
            timeout=POOL_TIMEOUT_S,
            kwargs={"autocommit": True, "row_factory": tuple_row,
                    **connection_timeouts(conninfo)},
            configure=self._configure, check=ConnectionPool.check_connection,
            name=f"docqa-{self.schema}")
        self.pool.wait(timeout=30)
        self._dim_lock = threading.Lock()

    def _configure(self, conn: psycopg.Connection) -> None:
        register_vector(conn)
        set_search_path(conn, self.schema)
        conn.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")
        conn.execute(f"SET lock_timeout = {LOCK_TIMEOUT_MS}")

    def close(self) -> None:
        self.pool.close()

    # corpus state -----------------------------------------------------------------------

    def revision(self) -> int:
        with self.pool.connection() as conn:
            return int(conn.execute("SELECT revision FROM corpus_state").fetchone()[0])

    def embedder_name(self) -> str | None:
        with self.pool.connection() as conn:
            return conn.execute("SELECT embedder FROM corpus_state").fetchone()[0]

    @staticmethod
    def _bump(conn: psycopg.Connection, embedder: str | None = None) -> None:
        conn.execute("UPDATE corpus_state SET revision = revision + 1, "
                     "embedder = coalesce(%s, embedder)", (embedder,))

    def embedding_dim(self) -> int:
        with self.pool.connection() as conn:
            return self._column_dim(conn)

    @staticmethod
    def _column_dim(conn: psycopg.Connection) -> int:
        # For pgvector the type modifier is the dimension.
        return int(conn.execute(
            "SELECT atttypmod FROM pg_attribute "
            "WHERE attrelid = 'chunks'::regclass AND attname = 'embedding'").fetchone()[0])

    def _ensure_dim(self, conn: psycopg.Connection, dim: int, replacing_all: bool) -> bool:
        """Make the embedding column vector(dim), inside the caller's transaction.

        Allowed only when no stored vector keeps another dimension: the table is empty,
        or every chunk is being re-embedded (then the column is emptied and the caller
        writes every vector and calls _restore_not_null). Returns True if it changed.
        """
        current = self._column_dim(conn)
        if current == dim:
            return False
        if not 1 <= dim <= 2000:  # the HNSW limit in pgvector 0.6
            raise ValueError(f"pgvector HNSW indexes support up to 2000 dimensions, got {dim}")
        has_rows = conn.execute("SELECT EXISTS (SELECT 1 FROM chunks)").fetchone()[0]
        if has_rows and not replacing_all:
            raise ValueError(f"stored vectors have {current} dimensions and the embedder gives "
                             f"{dim}: re-embed the corpus first")
        # Changing the type rewrites the column and rebuilds the HNSW index.
        if has_rows:
            conn.execute("ALTER TABLE chunks ALTER COLUMN embedding DROP NOT NULL")
            conn.execute(f"ALTER TABLE chunks ALTER COLUMN embedding TYPE vector({int(dim)}) "
                         "USING NULL")
        else:
            conn.execute(f"ALTER TABLE chunks ALTER COLUMN embedding TYPE vector({int(dim)})")
        return True

    # documents --------------------------------------------------------------------------

    def get_document(self, doc_id: str) -> DocumentRow | None:
        with self.pool.connection() as conn:
            row = conn.execute(f"SELECT {_DOC_COLUMNS} FROM documents d WHERE d.id = %s",
                               (doc_id,)).fetchone()
        return _doc(row) if row else None

    def list_documents(self) -> list[DocumentRow]:
        with self.pool.connection() as conn:
            rows = conn.execute(f"SELECT {_DOC_COLUMNS} FROM documents d ORDER BY d.slug, d.id"
                                ).fetchall()
        return [_doc(r) for r in rows]

    def add_document(self, doc: ParsedDocument, chunks: list[Chunk], embeddings: np.ndarray,
                     embedder: str) -> IngestResult:
        """Insert a parsed document in one transaction. The same content again is a no-op,
        unless an older TEXT_VERSION read it: then it is stored anew. A changed file with the
        same source name replaces the previous version. Raises EmbedderMismatch when the
        vectors of the other documents come from another embedder."""
        for last in (False, True):
            try:
                with self.pool.connection() as conn, conn.transaction():
                    return self._insert_document(conn, doc, chunks, embeddings, embedder)
            except psycopg.errors.UniqueViolation:
                # Another worker stored the same bytes, or another version of the file name,
                # between our check and our insert: look again, now that it is committed.
                if last:
                    raise
        raise AssertionError("unreachable")

    def _insert_document(self, conn: psycopg.Connection, doc: ParsedDocument,
                         chunks: list[Chunk], embeddings: np.ndarray,
                         embedder: str) -> IngestResult:
        doc_id = doc.sha256[:16]
        title = storable(doc.title)
        # Lock the previous version, if any, so two writers of one file name replace it one
        # after the other.
        rows = conn.execute("SELECT id, sha256, text_version FROM documents "
                            "WHERE source = %s OR sha256 = %s ORDER BY id FOR UPDATE",
                            (doc.source, doc.sha256)).fetchall()
        if any(sha == doc.sha256 and version >= TEXT_VERSION for _, sha, version in rows):
            return IngestResult(self._select_document(conn, doc_id), created=False)
        replaced = [r[0] for r in rows]
        conn.execute("DELETE FROM documents WHERE id = ANY(%s)", (replaced,))
        self._check_embedder(conn, embedder, doc_id)
        self._ensure_dim(conn, int(embeddings.shape[1]), replacing_all=False)
        conn.execute(
            "INSERT INTO documents (id, slug, title, source, content_type, sha256, "
            "pages, text_version) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (doc_id, doc.slug, title, doc.source, doc.content_type, doc.sha256,
             len(doc.pages), TEXT_VERSION))
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO pages (doc_id, page, text) VALUES (%s, %s, %s)",
                [(doc_id, n, storable(t)) for n, t in enumerate(doc.pages, start=1)])
            cur.executemany(
                "INSERT INTO chunks (doc_id, page, ord, start_char, end_char, title, "
                "text, terms, embedding) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                [(doc_id, c.page, c.ord, c.start, c.end, title, storable(c.text),
                  chunk_terms(title, c.text), embeddings[i].astype(np.float32))
                 for i, c in enumerate(chunks)])
        # Last, because every other writer waits for this row until the commit.
        conn.execute("SELECT 1 FROM corpus_state FOR UPDATE")
        self._check_embedder(conn, embedder, doc_id)
        self._bump(conn, embedder)
        return IngestResult(self._select_document(conn, doc_id), created=True,
                            replaced=next((i for i in replaced if i != doc_id), None))

    @staticmethod
    def _check_embedder(conn: psycopg.Connection, embedder: str, doc_id: str) -> None:
        stored = conn.execute("SELECT embedder FROM corpus_state").fetchone()[0]
        if stored != embedder and conn.execute(
                "SELECT EXISTS (SELECT 1 FROM chunks WHERE doc_id <> %s)", (doc_id,)
                ).fetchone()[0]:
            raise EmbedderMismatch(stored, embedder)

    @staticmethod
    def _select_document(conn: psycopg.Connection, doc_id: str) -> DocumentRow:
        return _doc(conn.execute(f"SELECT {_DOC_COLUMNS} FROM documents d WHERE d.id = %s",
                                 (doc_id,)).fetchone())

    def text_version(self, doc_id: str) -> int:
        """The TEXT_VERSION a stored document was read with (1 before it was recorded)."""
        with self.pool.connection() as conn:
            row = conn.execute("SELECT text_version FROM documents WHERE id = %s",
                               (doc_id,)).fetchone()
        return row[0] if row else 1

    def drop_other_version(self, source: str, sha256: str) -> str | None:
        """Delete the document of this file name if it has other content than ``sha256``;
        returns its id. For a file whose new content is stored under another name."""
        with self.pool.connection() as conn, conn.transaction():
            if conn.execute("SELECT 1 FROM documents WHERE sha256 = %s FOR SHARE",
                            (sha256,)).fetchone() is None:
                return None  # the new content was replaced in the meantime
            row = conn.execute("DELETE FROM documents WHERE source = %s AND sha256 <> %s "
                               "RETURNING id", (source, sha256)).fetchone()
            if row:
                self._bump(conn)
        return row[0] if row else None

    def delete_document(self, doc_id: str) -> bool:
        with self.pool.connection() as conn, conn.transaction():
            deleted = conn.execute("DELETE FROM documents WHERE id = %s", (doc_id,)).rowcount
            if deleted:
                self._bump(conn)
        return bool(deleted)

    def page_text(self, doc_id: str, page: int) -> str | None:
        with self.pool.connection() as conn:
            row = conn.execute("SELECT text FROM pages WHERE doc_id = %s AND page = %s",
                               (doc_id, page)).fetchone()
        return row[0] if row else None

    # chunks -----------------------------------------------------------------------------

    def load_chunks(self) -> tuple[list[ChunkRow], np.ndarray | None]:
        """All chunks plus their embedding matrix, for the in-process BM25 and numpy
        retrievers (the pg modes never load the corpus into memory)."""
        with self.pool.connection() as conn:
            rows = conn.execute(
                f"SELECT {_CHUNK_COLUMNS}, c.embedding FROM chunks c "
                "JOIN documents d ON d.id = c.doc_id ORDER BY c.id").fetchall()
        chunks = [ChunkRow(*r[:8]) for r in rows]
        if not rows:
            return chunks, None
        return chunks, np.stack([_as_array(r[8]) for r in rows])

    def chunk_texts(self) -> list[tuple[int, str]]:
        """Id and text of every chunk, without the vectors."""
        with self.pool.connection() as conn:
            return conn.execute("SELECT id, text FROM chunks ORDER BY id").fetchall()

    def mixed_vectors(self) -> bool:
        return False  # the column has one dimension

    def replace_embeddings(self, ids: list[int], embeddings: np.ndarray, embedder: str) -> None:
        """Replace the vectors of every chunk; CorpusChanged if ``ids`` are no longer all."""
        with self.pool.connection() as conn, conn.transaction():
            conn.execute("SET LOCAL statement_timeout = 0")  # may rebuild the HNSW index
            conn.execute("SET LOCAL lock_timeout = 0")
            changed = self._ensure_dim(conn, int(embeddings.shape[1]), replacing_all=True)
            with conn.cursor() as cur:
                cur.executemany("UPDATE chunks SET embedding = %s WHERE id = %s",
                                [(embeddings[i].astype(np.float32), cid)
                                 for i, cid in enumerate(ids)])
            # A document stored meanwhile either committed before this lock and is counted, or
            # waits for it and then sees the new embedder's name.
            conn.execute("SELECT 1 FROM corpus_state FOR UPDATE")
            now = {r[0] for r in conn.execute("SELECT id FROM chunks")}
            if now != set(ids):
                raise CorpusChanged("chunks were added or removed while they were re-embedded")
            if changed:  # every row has a vector again
                conn.execute("ALTER TABLE chunks ALTER COLUMN embedding SET NOT NULL")
            self._bump(conn, embedder)

    def counts(self) -> dict[str, int]:
        with self.pool.connection() as conn:
            docs, chunks = conn.execute(
                "SELECT (SELECT count(*) FROM documents), (SELECT count(*) FROM chunks)"
            ).fetchone()
        return {"documents": docs, "chunks": chunks}

    # retrieval in SQL -------------------------------------------------------------------

    def search_fts(self, query: str, n: int) -> list[tuple[ChunkRow, float]]:
        """Chunks matching any word of the query, ranked by ts_rank_cd (cover density,
        normalisation 1: divided by 1 + log of the chunk length)."""
        tsq = tsquery_any(query)
        if tsq is None:
            return []
        with self.pool.connection() as conn:
            rows = conn.execute(
                f"SELECT {_CHUNK_COLUMNS}, ts_rank_cd(c.tsv, q, 1) AS rank "
                "FROM chunks c JOIN documents d ON d.id = c.doc_id, "
                "to_tsquery('english'::regconfig, %s) q "
                "WHERE c.tsv @@ q ORDER BY rank DESC, c.id LIMIT %s", (tsq, n)).fetchall()
        return [(ChunkRow(*r[:8]), float(r[8])) for r in rows]

    def search_vector(self, vector: np.ndarray, n: int) -> list[tuple[ChunkRow, float]]:
        """Nearest chunks by cosine distance through the HNSW index; returns cosine
        similarity (1 - distance). hnsw.ef_search must be at least n, or the index scan
        returns fewer than n rows."""
        q = np.asarray(vector, dtype=np.float32)
        with self.pool.connection() as conn, conn.transaction():
            conn.execute("SELECT set_config('hnsw.ef_search', %s, true)",
                         (str(max(self.ef_search, n)),))
            # The inner ORDER BY embedding <=> q LIMIT n is the shape the HNSW index
            # serves; the join to documents happens on those n rows only.
            rows = conn.execute(
                f"SELECT {_CHUNK_COLUMNS}, nn.distance FROM ("
                "  SELECT id, embedding <=> %s AS distance FROM chunks"
                "  ORDER BY embedding <=> %s LIMIT %s) nn "
                "JOIN chunks c ON c.id = nn.id JOIN documents d ON d.id = c.doc_id "
                "ORDER BY nn.distance, c.id", (q, q, n)).fetchall()
        # A passage without a single word has a zero vector, and its cosine distance is NaN.
        return [(ChunkRow(*r[:8]), 1.0 - float(r[8])) for r in rows if not math.isnan(r[8])]

    def term_idf(self, terms: Iterable[str]) -> dict[str, float]:
        """Lucene style idf of each term, ln(1 + (N - df + 0.5) / (df + 0.5)), with N the
        number of chunks and df counted through the GIN index on ``terms``; the same
        numbers the in-process BM25 index gives, so the support gate behaves the same."""
        wanted = sorted(set(terms))
        with self.pool.connection() as conn:
            total = conn.execute("SELECT count(*) FROM chunks").fetchone()[0]
            rows = conn.execute(
                "SELECT t, (SELECT count(*) FROM chunks c WHERE c.terms @> ARRAY[t]) "
                "FROM unnest(%s::text[]) AS t", (wanted,)).fetchall() if wanted else []
        df = dict(rows)
        return {t: math.log(1.0 + (total - df.get(t, 0) + 0.5) / (df.get(t, 0) + 0.5))
                for t in wanted}

    # upload blobs (Kafka mode) ----------------------------------------------------------

    def put_blob(self, data: bytes) -> str:
        digest = hashlib.sha256(data).hexdigest()
        with self.pool.connection() as conn:
            conn.execute("INSERT INTO upload_blobs (sha256, data, size_bytes) "
                         "VALUES (%s, %s, %s) ON CONFLICT (sha256) DO NOTHING",
                         (digest, data, len(data)))
        return digest

    def get_blob(self, sha256: str) -> bytes:
        if not _SHA256.match(sha256):
            raise BlobError(f"not a SHA-256 hex digest: {sha256!r}")
        with self.pool.connection() as conn:
            row = conn.execute("SELECT data FROM upload_blobs WHERE sha256 = %s",
                               (sha256,)).fetchone()
        if row is None:
            raise BlobMissing(f"blob {sha256[:16]} not found in upload_blobs")
        data = bytes(row[0])
        if hashlib.sha256(data).hexdigest() != sha256:
            raise BlobCorrupt(f"blob {sha256[:16]} does not match its SHA-256")
        return data

    # ingest jobs (Kafka mode) -----------------------------------------------------------

    def get_job(self, doc_id: str) -> JobRow | None:
        with self.pool.connection() as conn:
            row = conn.execute(f"SELECT {_JOB_COLUMNS} FROM ingest_jobs WHERE doc_id = %s",
                               (doc_id,)).fetchone()
        return _job(row) if row else None

    def queue_job(self, doc_id: str, sha256: str, source: str,
                  correlation_id: str | None) -> JobRow:
        """Mark an upload as queued; a re-upload of a failed document starts over."""
        with self.pool.connection() as conn:
            row = conn.execute(
                "INSERT INTO ingest_jobs (doc_id, sha256, source, status, correlation_id) "
                "VALUES (%s, %s, %s, 'queued', %s) "
                "ON CONFLICT (doc_id) DO UPDATE SET status = 'queued', attempts = 0, "
                "error = NULL, source = excluded.source, "
                "correlation_id = excluded.correlation_id, updated_at = now() "
                f"RETURNING {_JOB_COLUMNS}", (doc_id, sha256, source, correlation_id)).fetchone()
        return _job(row)

    def start_attempt(self, doc_id: str, sha256: str, source: str, attempt: int,
                      correlation_id: str | None = None) -> None:
        """Record that a worker begins attempt number ``attempt``, before it does: a record
        that kills its worker is recognised when it is delivered again."""
        with self.pool.connection() as conn:
            conn.execute(
                "INSERT INTO ingest_jobs (doc_id, sha256, source, status, attempts, "
                "correlation_id) VALUES (%s, %s, %s, 'queued', %s, %s) "
                "ON CONFLICT (doc_id) DO UPDATE SET status = 'queued', "
                "attempts = excluded.attempts, updated_at = now()",
                (doc_id, sha256, source, attempt, correlation_id))

    def finish_job(self, doc_id: str, sha256: str, source: str, status: str, attempts: int,
                   error: str | None = None, correlation_id: str | None = None) -> None:
        """Record the worker's outcome (ingested or failed); creates the row if missing."""
        if status not in JOB_STATUSES:
            raise ValueError(f"unknown job status {status!r}")
        with self.pool.connection() as conn:
            conn.execute(
                "INSERT INTO ingest_jobs (doc_id, sha256, source, status, attempts, error, "
                "correlation_id) VALUES (%s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (doc_id) DO UPDATE SET status = excluded.status, "
                "attempts = excluded.attempts, error = excluded.error, updated_at = now()",
                (doc_id, sha256, source, status, attempts, error, correlation_id))

    def list_jobs(self) -> list[JobRow]:
        with self.pool.connection() as conn:
            rows = conn.execute(f"SELECT {_JOB_COLUMNS} FROM ingest_jobs "
                                "ORDER BY created_at, doc_id").fetchall()
        return [_job(r) for r in rows]

    def job_counts(self) -> dict[str, int]:
        """Uploads by status; one whose document has been replaced since is not counted."""
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT status, count(*) FROM ingest_jobs j WHERE status <> 'ingested' "
                "OR EXISTS (SELECT 1 FROM documents d WHERE d.id = j.doc_id) GROUP BY status"
                ).fetchall()
        counts = {status: 0 for status in JOB_STATUSES}
        counts.update(dict(rows))
        return counts

    # question analytics -----------------------------------------------------------------

    def record_question(self, payload: dict) -> bool:
        """Store one question.answered event; False if this event_id was already stored."""
        top = payload.get("top_source") or {}
        with self.pool.connection() as conn:
            inserted = conn.execute(
                "INSERT INTO question_events (event_id, occurred_at, question_sha256, refused, "
                "reason, support, citation_count, latency_ms, generator, retrieval_mode, "
                "cache_hit, top_doc_id, top_page) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (event_id) DO NOTHING",
                (payload["event_id"], payload["occurred_at"], payload["question_sha256"],
                 payload["refused"], payload["reason"], payload["support"],
                 payload["citation_count"], payload["latency_ms"], payload["generator"],
                 payload.get("mode"), bool(payload.get("cache_hit", False)),
                 top.get("doc_id"), top.get("page"))).rowcount
        return bool(inserted)

    def question_daily(self, days: int = 30) -> list[dict]:
        """Daily aggregates from the question_daily view, oldest first."""
        with self.pool.connection() as conn:
            cur = conn.execute("SELECT * FROM question_daily "
                               "WHERE day > current_date - %s ORDER BY day", (days,))
            names = [c.name for c in cur.description]
            rows = cur.fetchall()
        out = []
        for row in rows:
            item = dict(zip(names, row))
            item["day"] = item["day"].isoformat()
            out.append({k: float(v) if isinstance(v, Decimal) else v for k, v in item.items()})
        return out


class PgBlobStore:
    """The BlobStore interface over PgStore's upload_blobs table."""

    def __init__(self, store: PgStore) -> None:
        self.store = store

    def put(self, data: bytes) -> str:
        return self.store.put_blob(data)

    def get(self, sha256: str) -> bytes:
        return self.store.get_blob(sha256)
