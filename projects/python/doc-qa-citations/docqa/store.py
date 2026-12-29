# Author: Animesh Kumar Dubey

"""SQLite storage for documents, page text, chunks and their embeddings."""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from .ingest import Chunk, ParsedDocument
from .text import TEXT_VERSION

SCHEMA = """
CREATE TABLE IF NOT EXISTS documents (
    id TEXT PRIMARY KEY,
    slug TEXT NOT NULL,
    title TEXT NOT NULL,
    source TEXT NOT NULL,
    content_type TEXT NOT NULL,
    sha256 TEXT NOT NULL UNIQUE,
    pages INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pages (
    doc_id TEXT NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    page INTEGER NOT NULL,
    text TEXT NOT NULL,
    PRIMARY KEY (doc_id, page)
);
CREATE TABLE IF NOT EXISTS chunks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    doc_id TEXT NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    page INTEGER NOT NULL,
    ord INTEGER NOT NULL,
    start INTEGER NOT NULL,
    end INTEGER NOT NULL,
    text TEXT NOT NULL,
    embedding BLOB
);
CREATE INDEX IF NOT EXISTS chunks_doc ON chunks(doc_id);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
-- docqa.text.TEXT_VERSION that a document was read with; no row means version 1. A table of
-- its own, so a process of the previous release can still write to the same file.
CREATE TABLE IF NOT EXISTS text_versions (
    doc_id TEXT PRIMARY KEY REFERENCES documents(id) ON DELETE CASCADE,
    version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ingest_jobs (
    doc_id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    source TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    correlation_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

JOB_STATUSES = ("queued", "ingested", "failed")


class EmbedderMismatch(ValueError):
    """The stored vectors come from another embedder than this process uses. Vectors of two
    models cannot be compared, so nothing is searched or stored until they agree again."""

    def __init__(self, stored: str | None, configured: str) -> None:
        super().__init__(f"the stored vectors were built by {stored}, this process uses "
                         f"{configured}: re-embed the corpus first, by restarting every "
                         "process with the same embedder settings")


class CorpusChanged(RuntimeError):
    """Another process added or removed chunks while this one was re-embedding them."""


@dataclass(frozen=True)
class DocumentRow:
    id: str
    slug: str
    title: str
    source: str
    content_type: str
    sha256: str
    pages: int
    chunks: int
    created_at: str

    def to_dict(self) -> dict:
        return dict(self.__dict__)


@dataclass(frozen=True)
class ChunkRow:
    id: int
    doc_id: str
    slug: str
    title: str
    page: int
    start: int
    end: int
    text: str


@dataclass(frozen=True)
class JobRow:
    """Status of an upload that a Kafka worker ingests (queued, ingested or failed)."""

    doc_id: str
    sha256: str
    source: str
    status: str
    attempts: int
    error: str | None
    correlation_id: str | None
    created_at: str
    updated_at: str

    def to_dict(self) -> dict:
        return {"id": self.doc_id, "sha256": self.sha256, "source": self.source,
                "status": self.status, "attempts": self.attempts, "error": self.error,
                "correlation_id": self.correlation_id, "created_at": self.created_at,
                "updated_at": self.updated_at}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass(frozen=True)
class IngestResult:
    document: DocumentRow
    created: bool
    replaced: str | None = None

    def to_dict(self) -> dict:
        return {"created": self.created, "replaced": self.replaced, **self.document.to_dict()}


class Store:
    """One SQLite connection guarded by a lock; safe for FastAPI's thread pool.

    In Kafka mode the API and the worker are two processes on the same file, so the
    journal is WAL (readers do not block the writer) and a busy writer is waited for.
    """

    kind = "sqlite"

    def __init__(self, path: Path | str) -> None:
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        if self.path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.executescript(SCHEMA)
        self._lock = threading.Lock()

    def close(self) -> None:
        self._conn.close()

    @contextmanager
    def _write(self) -> Iterator[None]:
        """One write transaction that holds the file's write lock from its first read, so
        what it checks cannot change under it by another process."""
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            yield

    # meta -------------------------------------------------------------------------------

    def _get_meta(self, key: str) -> str | None:
        row = self._conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def _set_meta(self, key: str, value: str) -> None:
        self._conn.execute(
            "INSERT INTO meta(key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    def _bump_revision(self) -> None:
        self._set_meta("revision", str(int(self._get_meta("revision") or 0) + 1))

    def revision(self) -> int:
        with self._lock:
            return int(self._get_meta("revision") or 0)

    def embedder_name(self) -> str | None:
        with self._lock:
            return self._get_meta("embedder")

    # documents --------------------------------------------------------------------------

    def _document(self, where: str, args: tuple) -> DocumentRow | None:
        row = self._conn.execute(
            "SELECT d.id, d.slug, d.title, d.source, d.content_type, d.sha256, d.pages, "
            "(SELECT COUNT(*) FROM chunks c WHERE c.doc_id = d.id), d.created_at "
            f"FROM documents d WHERE {where}",
            args,
        ).fetchone()
        return DocumentRow(*row) if row else None

    def get_document(self, doc_id: str) -> DocumentRow | None:
        with self._lock:
            return self._document("d.id = ?", (doc_id,))

    def list_documents(self) -> list[DocumentRow]:
        with self._lock:
            ids = [r[0] for r in self._conn.execute("SELECT id FROM documents ORDER BY slug, id")]
            return [self._document("d.id = ?", (i,)) for i in ids]  # type: ignore[misc]

    def add_document(
        self, doc: ParsedDocument, chunks: list[Chunk], embeddings: np.ndarray, embedder: str
    ) -> IngestResult:
        """Insert a parsed document. Same content again is a no-op, unless an older
        TEXT_VERSION read it: then it is stored anew. A changed file with the same source
        name replaces the previous version. Raises EmbedderMismatch when the vectors of the
        other documents come from another embedder."""
        doc_id = doc.sha256[:16]
        with self._write():
            existing = self._document("d.sha256 = ?", (doc.sha256,))
            if existing and self._text_version(existing.id) >= TEXT_VERSION:
                return IngestResult(existing, created=False)
            replaced = [r[0] for r in self._conn.execute(
                "SELECT id FROM documents WHERE source = ? OR sha256 = ?",
                (doc.source, doc.sha256))]
            self._conn.executemany("DELETE FROM documents WHERE id = ?",
                                   [(i,) for i in replaced])
            stored = self._get_meta("embedder")
            if stored != embedder and self._conn.execute(
                    "SELECT EXISTS (SELECT 1 FROM chunks)").fetchone()[0]:
                raise EmbedderMismatch(stored, embedder)
            self._conn.execute(
                "INSERT INTO documents VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (doc_id, doc.slug, doc.title, doc.source, doc.content_type, doc.sha256,
                 len(doc.pages), _now()),
            )
            self._conn.execute("INSERT INTO text_versions VALUES (?, ?)", (doc_id, TEXT_VERSION))
            self._conn.executemany(
                "INSERT INTO pages VALUES (?, ?, ?)",
                [(doc_id, n, text) for n, text in enumerate(doc.pages, start=1)],
            )
            self._conn.executemany(
                "INSERT INTO chunks(doc_id, page, ord, start, end, text, embedding) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    (doc_id, c.page, c.ord, c.start, c.end, c.text,
                     embeddings[i].astype(np.float32).tobytes())
                    for i, c in enumerate(chunks)
                ],
            )
            self._set_meta("embedder", embedder)
            self._bump_revision()
            row = self._document("d.id = ?", (doc_id,))
            assert row is not None
            return IngestResult(row, created=True,
                                replaced=next((i for i in replaced if i != doc_id), None))

    def _text_version(self, doc_id: str) -> int:
        row = self._conn.execute("SELECT version FROM text_versions WHERE doc_id = ?",
                                 (doc_id,)).fetchone()
        return row[0] if row else 1

    def text_version(self, doc_id: str) -> int:
        """The TEXT_VERSION a stored document was read with (1 before it was recorded)."""
        with self._lock:
            return self._text_version(doc_id)

    def drop_other_version(self, source: str, sha256: str) -> str | None:
        """Delete the document of this file name if it has other content than ``sha256``;
        returns its id. For a file whose new content is stored under another name."""
        with self._write():
            row = self._conn.execute("SELECT id FROM documents WHERE source = ? AND sha256 <> ?",
                                     (source, sha256)).fetchone()
            if row is None or self._document("d.sha256 = ?", (sha256,)) is None:
                return None  # nothing to drop, or the new content was replaced meanwhile
            self._conn.execute("DELETE FROM documents WHERE id = ?", row)
            self._bump_revision()
            return row[0]

    def delete_document(self, doc_id: str) -> bool:
        with self._lock, self._conn:
            deleted = self._conn.execute("DELETE FROM documents WHERE id = ?", (doc_id,)).rowcount
            if deleted:
                self._bump_revision()
            return bool(deleted)

    def page_text(self, doc_id: str, page: int) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT text FROM pages WHERE doc_id = ? AND page = ?", (doc_id, page)
            ).fetchone()
            return row[0] if row else None

    # chunks -----------------------------------------------------------------------------

    def load_chunks(self) -> tuple[list[ChunkRow], np.ndarray | None]:
        """All chunks in a stable order plus their embedding matrix (None if empty)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT c.id, c.doc_id, d.slug, d.title, c.page, c.start, c.end, c.text, "
                "c.embedding FROM chunks c JOIN documents d ON d.id = c.doc_id ORDER BY c.id"
            ).fetchall()
        chunks = [ChunkRow(*r[:8]) for r in rows]
        if not rows:
            return chunks, None
        matrix = np.stack([np.frombuffer(r[8], dtype=np.float32) for r in rows])
        return chunks, matrix

    def chunk_texts(self) -> list[tuple[int, str]]:
        """Id and text of every chunk, without the vectors."""
        with self._lock:
            return self._conn.execute("SELECT id, text FROM chunks ORDER BY id").fetchall()

    def mixed_vectors(self) -> bool:
        """Vectors of different lengths side by side (an older release could store them)."""
        with self._lock:
            return self._conn.execute(
                "SELECT COUNT(DISTINCT length(embedding)) FROM chunks").fetchone()[0] > 1

    def replace_embeddings(self, ids: list[int], embeddings: np.ndarray, embedder: str) -> None:
        """Replace the vectors of every chunk; CorpusChanged if ``ids`` are no longer all."""
        with self._write():
            if {r[0] for r in self._conn.execute("SELECT id FROM chunks")} != set(ids):
                raise CorpusChanged("chunks were added or removed while they were re-embedded")
            self._conn.executemany(
                "UPDATE chunks SET embedding = ? WHERE id = ?",
                [(embeddings[i].astype(np.float32).tobytes(), cid) for i, cid in enumerate(ids)],
            )
            self._set_meta("embedder", embedder)
            self._bump_revision()

    def counts(self) -> dict[str, int]:
        with self._lock:
            docs = self._conn.execute("SELECT COUNT(*) FROM documents").fetchone()[0]
            chunks = self._conn.execute("SELECT COUNT(*) FROM chunks").fetchone()[0]
        return {"documents": docs, "chunks": chunks}

    # ingest jobs (Kafka mode) -----------------------------------------------------------

    def _job(self, doc_id: str) -> JobRow | None:
        row = self._conn.execute(
            "SELECT doc_id, sha256, source, status, attempts, error, correlation_id, "
            "created_at, updated_at FROM ingest_jobs WHERE doc_id = ?", (doc_id,)
        ).fetchone()
        return JobRow(*row) if row else None

    def get_job(self, doc_id: str) -> JobRow | None:
        with self._lock:
            return self._job(doc_id)

    def queue_job(self, doc_id: str, sha256: str, source: str,
                  correlation_id: str | None) -> JobRow:
        """Mark an upload as queued; a re-upload of a failed document starts over."""
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO ingest_jobs VALUES (?, ?, ?, 'queued', 0, NULL, ?, ?, ?) "
                "ON CONFLICT(doc_id) DO UPDATE SET status = 'queued', attempts = 0, "
                "error = NULL, source = excluded.source, "
                "correlation_id = excluded.correlation_id, updated_at = excluded.updated_at",
                (doc_id, sha256, source, correlation_id, now, now),
            )
            job = self._job(doc_id)
        assert job is not None
        return job

    def start_attempt(self, doc_id: str, sha256: str, source: str, attempt: int,
                      correlation_id: str | None = None) -> None:
        """Record that a worker begins attempt number ``attempt``, before it does: a record
        that kills its worker is recognised when it is delivered again."""
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO ingest_jobs VALUES (?, ?, ?, 'queued', ?, NULL, ?, ?, ?) "
                "ON CONFLICT(doc_id) DO UPDATE SET status = 'queued', "
                "attempts = excluded.attempts, updated_at = excluded.updated_at",
                (doc_id, sha256, source, attempt, correlation_id, now, now))

    def finish_job(self, doc_id: str, sha256: str, source: str, status: str, attempts: int,
                   error: str | None = None, correlation_id: str | None = None) -> None:
        """Record the worker's outcome (ingested or failed); creates the row if missing."""
        if status not in JOB_STATUSES:
            raise ValueError(f"unknown job status {status!r}")
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO ingest_jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(doc_id) DO UPDATE SET status = excluded.status, "
                "attempts = excluded.attempts, error = excluded.error, "
                "updated_at = excluded.updated_at",
                (doc_id, sha256, source, status, attempts, error, correlation_id, now, now),
            )

    def list_jobs(self) -> list[JobRow]:
        with self._lock:
            ids = [r[0] for r in self._conn.execute(
                "SELECT doc_id FROM ingest_jobs ORDER BY created_at, doc_id")]
            return [self._job(i) for i in ids]  # type: ignore[misc]

    def job_counts(self) -> dict[str, int]:
        """Uploads by status; one whose document has been replaced since is not counted."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) FROM ingest_jobs j WHERE status <> 'ingested' "
                "OR EXISTS (SELECT 1 FROM documents d WHERE d.id = j.doc_id) GROUP BY status"
            ).fetchall()
        counts = {status: 0 for status in JOB_STATUSES}
        counts.update({status: n for status, n in rows})
        return counts


def store_errors() -> tuple[type[BaseException], ...]:
    """Database errors of either backend (psycopg only if it is installed)."""
    try:
        import psycopg
    except ImportError:  # pragma: no cover - psycopg is in requirements.txt
        return (sqlite3.Error,)
    return (sqlite3.Error, psycopg.Error)


def open_store(settings) -> "Store":
    """PostgreSQL when DATABASE_URL is set (system of record), else the SQLite file."""
    if settings.database_url:
        from .pgstore import PgStore

        return PgStore(settings.database_url, settings.db_schema,  # type: ignore[return-value]
                       min_size=settings.db_pool_min, max_size=settings.db_pool_max,
                       auto_migrate=settings.db_auto_migrate,
                       ef_search=settings.hnsw_ef_search)
    return Store(settings.db_path)


def open_blob_store(settings, store):
    """Where uploads wait for the worker: Postgres rows with a PgStore, else files."""
    if getattr(store, "kind", None) == "postgres":
        from .pgstore import PgBlobStore

        return PgBlobStore(store)
    from .blobs import BlobStore

    return BlobStore(settings.blob_dir)
