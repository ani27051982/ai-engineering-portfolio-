# Author: Animesh Kumar Dubey

"""PostgreSQL store with pgvector: the system of record when DATABASE_URL is set.

Same interface and the same ordering guarantees as MemoryStore, so the query engine
gives the same answers on either store. What only Postgres does here:

* local search paths come from one recursive CTE over ``relations`` (edges walked from
  either end, simple paths only, up to LOCAL_MAX_HOPS), ordered like the in-memory walk;
* chunk and entity search use HNSW indexes on cosine distance;
* graph rebuilds, and community rebuilds, are each serialised across processes with an
  advisory lock, and every replace (document index, graph, communities) is one transaction;
* extraction runs keep token and cost accounting in ``extraction_runs``.

sslmode and other connection options come from DATABASE_URL as libpq reads them.
Connections come from a small pool written here (psycopg-pool is not a dependency). The
advisory locks are held on connections of their own, outside the pool, so that waiting for a
lock never takes a connection from the holder or from a query.
"""

from __future__ import annotations

import threading
import time
import zlib
from collections import defaultdict
from collections.abc import Iterable, Iterator
from contextlib import AbstractContextManager, contextmanager
from typing import Any

import numpy as np
import psycopg
from pgvector.psycopg import register_vector
from psycopg import sql
from psycopg.types.json import Jsonb

from ..migrate import check_schema_name, migrate, with_timeouts
from ..models import (
    Chunk,
    ChunkExtraction,
    Claim,
    Community,
    CommunityReport,
    Document,
    Entity,
    ExtractionOutput,
    ExtractionRun,
    Finding,
    IndexState,
    IndexStats,
    Path,
    Relation,
)
from ..resolution import ResolvedGraph
from .base import PATH_LIMIT, path_sort_key

_PATHS_SQL = """
WITH RECURSIVE edges AS (
    SELECT relation_id, source_id AS a, target_id AS b FROM relations
    UNION ALL
    SELECT relation_id, target_id AS a, source_id AS b FROM relations
), walk (entity_ids, relation_ids, depth) AS (
    SELECT ARRAY[e.a, e.b], ARRAY[e.relation_id], 1
    FROM edges e
    WHERE e.a = ANY(%(seeds)s) AND e.a <> e.b
    UNION ALL
    SELECT w.entity_ids || e.b, w.relation_ids || e.relation_id, w.depth + 1
    FROM walk w
    JOIN edges e ON e.a = w.entity_ids[w.depth + 1]
    WHERE w.depth < %(max_hops)s AND NOT (e.b = ANY(w.entity_ids))
)
SELECT entity_ids, relation_ids
FROM walk
ORDER BY depth, array_to_string(entity_ids, ',') COLLATE "C", array_to_string(relation_ids, ',') COLLATE "C"
LIMIT %(limit)s
"""


STATEMENT_TIMEOUT_MS = 30_000
LOCK_TIMEOUT_S = 300.0  # a community rebuild with a model can hold its lock for minutes
IDLE_CHECK_S = 10.0  # a connection idle for longer is tested before it is handed out


class PoolTimeout(psycopg.OperationalError):
    """Every connection of the pool stayed in use for the whole wait."""


def _vec(value: Any) -> list[float] | None:
    if value is None:
        return None
    if hasattr(value, "to_list"):
        return [float(x) for x in value.to_list()]
    return [float(x) for x in np.asarray(value).tolist()]


class _Pool:
    """A fixed-size connection pool: connections are opened lazily up to ``size``; a broken
    one is discarded, which lets a waiting caller open its replacement."""

    def __init__(self, conninfo: str, schema: str, size: int) -> None:
        self.conninfo = conninfo
        self.schema = schema
        self.size = max(2, size)
        self._idle: list[tuple[psycopg.Connection, float]] = []  # (connection, idle since)
        self._opened = 0
        self._changed = threading.Condition()
        self._closed = False

    def open(self) -> psycopg.Connection:
        conn = psycopg.connect(self.conninfo, autocommit=True)
        try:
            conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(self.schema)))
            conn.execute("SET hnsw.ef_search = 100")
            conn.execute(sql.SQL("SET statement_timeout = {}").format(sql.Literal(STATEMENT_TIMEOUT_MS)))
            register_vector(conn)
        except BaseException:
            conn.close()
            raise
        return conn

    def _take(self, timeout: float) -> tuple[psycopg.Connection, float] | None:
        """An idle connection, or None when the caller may open a new one."""
        deadline = time.monotonic() + timeout
        with self._changed:
            while True:
                if self._closed:
                    raise RuntimeError("the store is closed")
                if self._idle:
                    return self._idle.pop()
                if self._opened < self.size:
                    self._opened += 1
                    return None
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise PoolTimeout(f"no free database connection within {timeout:.0f} s")
                self._changed.wait(remaining)

    def _checkout(self, timeout: float) -> psycopg.Connection:
        while True:
            taken = self._take(timeout)
            if taken is None:
                try:
                    return self.open()
                except BaseException:
                    self._forget()
                    raise
            conn, since = taken
            if conn.closed or time.monotonic() - since > IDLE_CHECK_S:
                try:  # the server may have restarted while the connection was idle
                    conn.execute("SELECT 1")
                except psycopg.Error:
                    self._discard(conn)
                    continue
            return conn

    @contextmanager
    def connection(self, timeout: float = 30.0) -> Iterator[psycopg.Connection]:
        conn = self._checkout(timeout)
        try:
            yield conn
        except BaseException:
            if not conn.closed and conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                conn.close()
            raise
        finally:
            if conn.closed or self._closed:
                self._discard(conn)
            else:
                with self._changed:
                    self._idle.append((conn, time.monotonic()))
                    self._changed.notify()

    def _discard(self, conn: psycopg.Connection) -> None:
        try:
            conn.close()
        finally:
            self._forget()

    def _forget(self) -> None:
        with self._changed:
            self._opened -= 1
            self._changed.notify()

    def close(self) -> None:
        with self._changed:
            self._closed = True
            idle, self._idle = self._idle, []
            self._changed.notify_all()
        for conn, _ in idle:
            conn.close()


class _ClusterLock:
    """An advisory lock across every process that uses the schema. Threads of one process
    queue for it here first, so at most one connection per process waits in the database."""

    def __init__(self, pool: _Pool, name: str) -> None:
        self._pool = pool
        self._key = zlib.crc32(f"{name}:{pool.schema}".encode())
        self._local = threading.Lock()

    @contextmanager
    def held(self, timeout_s: float = LOCK_TIMEOUT_S) -> Iterator[None]:
        deadline = time.monotonic() + timeout_s
        if not self._local.acquire(timeout=timeout_s):
            raise PoolTimeout(f"another thread kept the index lock for {timeout_s:.0f} s")
        try:
            conn = self._pool.open()
            try:
                remaining_ms = max(1, int((deadline - time.monotonic()) * 1000))
                conn.execute("SET statement_timeout = 0")
                conn.execute(sql.SQL("SET lock_timeout = {}").format(sql.Literal(remaining_ms)))
                # the server drops the lock soon after a holder's host vanished
                for option, value in (("idle", 20), ("interval", 5), ("count", 3)):
                    conn.execute(f"SET tcp_keepalives_{option} = {value}")
                conn.execute("SELECT pg_advisory_lock(%s)", (self._key,))
                yield
            finally:
                conn.close()  # ends the session, which releases the lock
        finally:
            self._local.release()


class PostgresStore:
    backend = "postgres"

    def __init__(
        self, conninfo: str, *, schema: str = "public", dim: int = 384, pool_size: int = 4, auto_migrate: bool = False
    ) -> None:
        self.schema = check_schema_name(schema)
        self.dim = dim
        if auto_migrate:
            migrate(conninfo, schema, dim)
        self.pool = _Pool(with_timeouts(conninfo), self.schema, pool_size)
        self._graph_lock = _ClusterLock(self.pool, "graphrag-graph")
        self._community_lock = _ClusterLock(self.pool, "graphrag-communities")

    # ------------------------------------------------------------------ helpers

    def _all(self, query: str, params: Any = None) -> list[tuple]:
        with self.pool.connection() as conn:
            return conn.execute(query, params).fetchall()

    def _one(self, query: str, params: Any = None) -> tuple | None:
        with self.pool.connection() as conn:
            return conn.execute(query, params).fetchone()

    # ------------------------------------------------------------------ documents

    _DOC = "doc_id, title, doc_type, entity, content, content_hash, source, indexed_hash"

    @staticmethod
    def _doc(row: tuple) -> Document:
        return Document(
            row[0], row[1], row[2], row[3], row[4], row[5].strip(), row[6], row[7].strip() if row[7] else None
        )

    def upsert_document(self, doc: Document) -> str:
        with self.pool.connection() as conn, conn.transaction():
            row = conn.execute(
                "SELECT content_hash, indexed_hash FROM documents WHERE doc_id = %s FOR UPDATE", (doc.doc_id,)
            ).fetchone()
            if row and row[0].strip() == doc.content_hash:
                return "unchanged"
            doc.indexed_hash = row[1].strip() if row and row[1] else None
            conn.execute(
                "INSERT INTO documents (doc_id, title, doc_type, entity, content, content_hash, source, indexed_hash)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
                " ON CONFLICT (doc_id) DO UPDATE SET title = EXCLUDED.title, doc_type = EXCLUDED.doc_type,"
                " entity = EXCLUDED.entity, content = EXCLUDED.content, content_hash = EXCLUDED.content_hash,"
                " source = EXCLUDED.source, updated_at = now()",
                (
                    doc.doc_id,
                    doc.title,
                    doc.doc_type,
                    doc.entity,
                    doc.content,
                    doc.content_hash,
                    doc.source,
                    doc.indexed_hash,
                ),
            )
            return "updated" if row else "created"

    def get_document(self, doc_id: str) -> Document | None:
        row = self._one(f"SELECT {self._DOC} FROM documents WHERE doc_id = %s", (doc_id,))
        return self._doc(row) if row else None

    def list_documents(self) -> list[Document]:
        return [self._doc(r) for r in self._all(f'SELECT {self._DOC} FROM documents ORDER BY doc_id COLLATE "C"')]

    def delete_document(self, doc_id: str) -> bool:
        with self.pool.connection() as conn, conn.transaction():
            deleted = conn.execute("DELETE FROM documents WHERE doc_id = %s", (doc_id,)).rowcount > 0
            if deleted:
                conn.execute("UPDATE graph_meta SET index_revision = index_revision + 1")
            return deleted

    # ------------------------------------------------------------------ indexing

    def replace_document_index(
        self, doc_id: str, content_hash: str, chunks: list[Chunk], extractions: list[ChunkExtraction]
    ) -> bool:
        with self.pool.connection() as conn, conn.transaction():
            # the row lock makes two runs over the same document take turns
            row = conn.execute("SELECT content_hash FROM documents WHERE doc_id = %s FOR UPDATE", (doc_id,)).fetchone()
            if row is None or row[0].strip() != content_hash:
                return False
            conn.execute("DELETE FROM chunks WHERE doc_id = %s", (doc_id,))
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO chunks (chunk_id, doc_id, ordinal, section, text, tokens, embedding, embedder)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                    [
                        (
                            c.chunk_id,
                            c.doc_id,
                            c.ordinal,
                            c.section,
                            c.text,
                            c.tokens,
                            np.asarray(c.embedding, dtype=np.float32) if c.embedding is not None else None,
                            c.embedder,
                        )
                        for c in chunks
                    ],
                )
                cur.executemany(
                    "INSERT INTO chunk_extractions (chunk_id, doc_id, extractor, prompt_version, output,"
                    " prompt_tokens, completion_tokens, status, error) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    [
                        (
                            e.chunk_id,
                            e.doc_id,
                            e.extractor,
                            e.prompt_version,
                            Jsonb(e.output.model_dump()),
                            e.prompt_tokens,
                            e.completion_tokens,
                            e.status,
                            e.error,
                        )
                        for e in extractions
                    ],
                )
            conn.execute(
                "UPDATE documents SET indexed_hash = %s, updated_at = now() WHERE doc_id = %s", (content_hash, doc_id)
            )
            conn.execute("UPDATE graph_meta SET index_revision = index_revision + 1")
            return True

    def set_chunk_embeddings(self, rows: list[tuple[str, str, list[float]]], embedder: str) -> None:
        with self.pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.executemany(
                "UPDATE chunks SET embedding = %s, embedder = %s WHERE chunk_id = %s AND text = %s",
                [(np.asarray(v, dtype=np.float32), embedder, chunk_id, text) for chunk_id, text, v in rows],
            )

    def all_extractions(self) -> list[ChunkExtraction]:
        rows = self._all(
            "SELECT chunk_id, doc_id, extractor, prompt_version, output, prompt_tokens,"
            ' completion_tokens, status, error FROM chunk_extractions ORDER BY chunk_id COLLATE "C"'
        )
        return [
            ChunkExtraction(r[0], r[1], r[2], r[3], ExtractionOutput.model_validate(r[4]), r[5], r[6], r[7], r[8])
            for r in rows
        ]

    _CHUNK = "chunk_id, doc_id, ordinal, section, text, tokens, embedding, embedder"

    @staticmethod
    def _chunk(row: tuple) -> Chunk:
        return Chunk(row[0], row[1], row[2], row[3], row[4], row[5], _vec(row[6]), row[7])

    def all_chunks(self) -> list[Chunk]:
        return [
            self._chunk(r) for r in self._all(f'SELECT {self._CHUNK} FROM chunks ORDER BY doc_id COLLATE "C", ordinal')
        ]

    def get_chunks(self, chunk_ids: Iterable[str]) -> dict[str, Chunk]:
        ids = list(dict.fromkeys(chunk_ids))
        if not ids:
            return {}
        rows = self._all(f"SELECT {self._CHUNK} FROM chunks WHERE chunk_id = ANY(%s)", (ids,))
        found = {r[0]: self._chunk(r) for r in rows}
        return {cid: found[cid] for cid in ids if cid in found}

    def graph_lock(self) -> AbstractContextManager[None]:
        """Serialise graph rebuilds across every process using this schema."""
        return self._graph_lock.held()

    def community_lock(self) -> AbstractContextManager[None]:
        """Serialise community rebuilds; a graph rebuild does not wait for their model calls."""
        return self._community_lock.held()

    def replace_graph(
        self,
        graph: ResolvedGraph,
        stats: IndexStats,
        *,
        index_revision: int | None = None,
        embedder: str | None = None,
    ) -> int:
        with self.pool.connection() as conn, conn.transaction():
            for table in ("claims", "entity_mentions", "relations", "entities"):
                conn.execute(sql.SQL("DELETE FROM {}").format(sql.Identifier(table)))
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO entities (entity_id, name, type, description, aliases, degree, embedding)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    [
                        (
                            e.entity_id,
                            e.name,
                            e.type,
                            e.description,
                            list(e.aliases),
                            e.degree,
                            np.asarray(e.embedding, dtype=np.float32) if e.embedding is not None else None,
                        )
                        for e in graph.entities
                    ],
                )
                cur.executemany(
                    "INSERT INTO relations (relation_id, source_id, target_id, type, description, weight, chunk_ids)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    [
                        (r.relation_id, r.source_id, r.target_id, r.type, r.description, r.weight, list(r.chunk_ids))
                        for r in graph.relations
                    ],
                )
                cur.executemany(
                    "INSERT INTO entity_mentions (ordinal, entity_id, chunk_id, doc_id) VALUES (%s, %s, %s, %s)",
                    [(i, m.entity_id, m.chunk_id, m.doc_id) for i, m in enumerate(graph.mentions)],
                )
                cur.executemany(
                    "INSERT INTO claims (claim_id, ordinal, entity_id, type, description, chunk_id, doc_id)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    [
                        (c.claim_id, i, c.entity_id, c.type, c.description, c.chunk_id, c.doc_id)
                        for i, c in enumerate(graph.claims)
                    ],
                )
            row = conn.execute(
                "UPDATE graph_meta SET revision = revision + 1, graph_revision = revision + 1,"
                " graph_index_revision = coalesce(%s, graph_index_revision), entity_embedder = %s,"
                " revision_key = gen_random_uuid()::text, stats = %s RETURNING graph_revision",
                (index_revision, embedder, Jsonb({"n_chunks": stats.n_chunks, "df": stats.df})),
            ).fetchone()
            assert row is not None
            return int(row[0])

    def replace_communities(
        self,
        communities: list[Community],
        reports: list[CommunityReport],
        graph_revision: int,
        *,
        embedder: str | None = None,
    ) -> int:
        with self.pool.connection() as conn, conn.transaction():
            conn.execute("DELETE FROM communities")  # members and reports cascade
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO communities (community_id, ordinal, level, parent_id, membership_hash)"
                    " VALUES (%s, %s, %s, %s, %s)",
                    [(c.community_id, i, c.level, c.parent_id, c.membership_hash) for i, c in enumerate(communities)],
                )
                cur.executemany(
                    "INSERT INTO community_members (community_id, position, entity_id) VALUES (%s, %s, %s)",
                    [(c.community_id, i, e) for c in communities for i, e in enumerate(c.entity_ids)],
                )
                cur.executemany(
                    "INSERT INTO community_reports (community_id, level, title, summary, rating, findings, generator,"
                    " input_hash, embedding) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    [
                        (
                            r.community_id,
                            r.level,
                            r.title,
                            r.summary,
                            r.rating,
                            Jsonb(
                                [
                                    {"summary": f.summary, "explanation": f.explanation, "chunk_ids": f.chunk_ids}
                                    for f in r.findings
                                ]
                            ),
                            r.generator,
                            r.input_hash,
                            np.asarray(r.embedding, dtype=np.float32) if r.embedding is not None else None,
                        )
                        for r in reports
                    ],
                )
            row = conn.execute(
                "UPDATE graph_meta SET revision = revision + 1, community_revision = %s, report_embedder = %s,"
                " revision_key = gen_random_uuid()::text RETURNING revision",
                (graph_revision, embedder),
            ).fetchone()
            assert row is not None
            return int(row[0])

    _RUN_FIELDS = (
        "run_id",
        "mode",
        "extractor",
        "prompt_version",
        "docs_seen",
        "docs_extracted",
        "docs_deleted",
        "chunks_extracted",
        "chunks_skipped",
        "llm_calls",
        "prompt_tokens",
        "completion_tokens",
        "cost_usd",
        "reports_generated",
        "reports_reused",
        "started_at",
        "finished_at",
        "status",
        "graph_revision",
        "failures",
    )

    def record_run(self, run: ExtractionRun) -> None:
        cols = ", ".join(self._RUN_FIELDS)
        marks = ", ".join(["%s"] * len(self._RUN_FIELDS))
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in self._RUN_FIELDS[1:])
        with self.pool.connection() as conn:
            conn.execute(
                f"INSERT INTO extraction_runs ({cols}) VALUES ({marks}) ON CONFLICT (run_id) DO UPDATE SET {updates}",
                tuple(getattr(run, f) for f in self._RUN_FIELDS),
            )

    def runs(self, limit: int = 20) -> list[ExtractionRun]:
        rows = self._all(
            f"SELECT {', '.join(self._RUN_FIELDS)} FROM extraction_runs ORDER BY seq DESC LIMIT %s", (limit,)
        )
        out = []
        for row in rows:
            data = dict(zip(self._RUN_FIELDS, row, strict=True))
            data["cost_usd"] = float(data["cost_usd"])
            out.append(ExtractionRun(**data))
        return out

    # ------------------------------------------------------------------ revisions

    def _meta(self) -> tuple:
        row = self._one("SELECT revision, graph_revision, community_revision FROM graph_meta")
        return row or (0, 0, 0)

    def revision(self) -> int:
        return int(self._meta()[0])

    def graph_revision(self) -> int:
        return int(self._meta()[1])

    def community_revision(self) -> int:
        return int(self._meta()[2])

    def revision_key(self) -> str:
        row = self._one("SELECT revision_key, revision FROM graph_meta")
        return f"{row[0]}-{row[1]}" if row else ""

    def index_state(self) -> IndexState:
        row = self._one(
            "SELECT index_revision, graph_index_revision, graph_revision, community_revision,"
            " entity_embedder, report_embedder, EXISTS (SELECT 1 FROM chunks WHERE embedder IS NULL) FROM graph_meta"
        )
        return IndexState(*row) if row else IndexState()

    def index_stats(self) -> IndexStats:
        row = self._one("SELECT stats FROM graph_meta")
        data = row[0] if row else {}
        return IndexStats(n_chunks=int(data.get("n_chunks", 0)), df={k: int(v) for k, v in data.get("df", {}).items()})

    # ------------------------------------------------------------------ graph reads

    _ENTITY = "entity_id, name, type, description, aliases, degree, embedding"
    _RELATION = "relation_id, source_id, target_id, type, description, weight, chunk_ids"

    @staticmethod
    def _entity(row: tuple) -> Entity:
        return Entity(row[0], row[1], row[2], row[3], list(row[4]), row[5], _vec(row[6]))

    @staticmethod
    def _relation(row: tuple) -> Relation:
        return Relation(row[0], row[1], row[2], row[3], row[4], float(row[5]), list(row[6]))

    def entities(self) -> list[Entity]:
        return [
            self._entity(r) for r in self._all(f'SELECT {self._ENTITY} FROM entities ORDER BY entity_id COLLATE "C"')
        ]

    def get_entities(self, entity_ids: Iterable[str]) -> dict[str, Entity]:
        ids = list(dict.fromkeys(entity_ids))
        if not ids:
            return {}
        found = {
            r[0]: self._entity(r)
            for r in self._all(f"SELECT {self._ENTITY} FROM entities WHERE entity_id = ANY(%s)", (ids,))
        }
        return {e: found[e] for e in ids if e in found}

    def relations(self) -> list[Relation]:
        return [
            self._relation(r)
            for r in self._all(f'SELECT {self._RELATION} FROM relations ORDER BY relation_id COLLATE "C"')
        ]

    def get_relations(self, relation_ids: Iterable[str]) -> dict[str, Relation]:
        ids = list(dict.fromkeys(relation_ids))
        if not ids:
            return {}
        found = {
            r[0]: self._relation(r)
            for r in self._all(f"SELECT {self._RELATION} FROM relations WHERE relation_id = ANY(%s)", (ids,))
        }
        return {r: found[r] for r in ids if r in found}

    def relations_of(self, entity_id: str) -> list[Relation]:
        return [
            self._relation(r)
            for r in self._all(
                f"SELECT {self._RELATION} FROM relations WHERE source_id = %s OR target_id = %s"
                ' ORDER BY relation_id COLLATE "C"',
                (entity_id, entity_id),
            )
        ]

    _CLAIM = "claim_id, entity_id, type, description, chunk_id, doc_id"

    def claims_for(self, entity_ids: Iterable[str]) -> list[Claim]:
        ids = list(set(entity_ids))
        if not ids:
            return []
        return [
            Claim(*r)
            for r in self._all(f"SELECT {self._CLAIM} FROM claims WHERE entity_id = ANY(%s) ORDER BY ordinal", (ids,))
        ]

    def all_claims(self) -> list[Claim]:
        return [Claim(*r) for r in self._all(f"SELECT {self._CLAIM} FROM claims ORDER BY ordinal")]

    def chunk_ids_for_entities(self, entity_ids: Iterable[str]) -> dict[str, list[str]]:
        ids = list(set(entity_ids))
        if not ids:
            return {}
        result: dict[str, list[str]] = defaultdict(list)
        for entity_id, chunk_id in self._all(
            "SELECT entity_id, chunk_id FROM entity_mentions WHERE entity_id = ANY(%s) ORDER BY ordinal", (ids,)
        ):
            result[entity_id].append(chunk_id)
        return {k: sorted(v) for k, v in result.items()}

    def enumerate_paths(self, seeds: list[str], max_hops: int, limit: int = PATH_LIMIT) -> list[Path]:
        """Simple paths of 1..max_hops relations from the seeds, from one recursive CTE."""
        if not seeds or max_hops < 1:
            return []
        rows = self._all(_PATHS_SQL, {"seeds": list(dict.fromkeys(seeds)), "max_hops": max_hops, "limit": limit})
        paths = [Path(tuple(r[0]), tuple(r[1])) for r in rows]
        paths.sort(key=path_sort_key)
        return paths

    def communities(self, level: int | None = None) -> list[Community]:
        rows = self._all(
            "SELECT c.community_id, c.level, c.parent_id, c.membership_hash,"
            " coalesce(array_agg(m.entity_id ORDER BY m.position) FILTER (WHERE m.entity_id IS NOT NULL), '{}')"
            " FROM communities c LEFT JOIN community_members m USING (community_id)"
            " WHERE %(level)s::int IS NULL OR c.level = %(level)s::int"
            " GROUP BY c.community_id, c.ordinal ORDER BY c.ordinal",
            {"level": level},
        )
        return [Community(r[0], r[1], r[2], list(r[4]), r[3]) for r in rows]

    def reports(self, level: int | None = None) -> list[CommunityReport]:
        rows = self._all(
            "SELECT r.community_id, r.level, r.title, r.summary, r.rating, r.findings, r.generator, r.input_hash,"
            " r.embedding FROM community_reports r JOIN communities c USING (community_id)"
            " WHERE %(level)s::int IS NULL OR r.level = %(level)s::int ORDER BY c.ordinal",
            {"level": level},
        )
        return [
            CommunityReport(
                r[0],
                r[1],
                r[2],
                r[3],
                float(r[4]),
                [Finding(f["summary"], f["explanation"], list(f["chunk_ids"])) for f in r[5]],
                r[6],
                r[7],
                _vec(r[8]),
            )
            for r in rows
        ]

    # ------------------------------------------------------------------ vector search

    def search_chunks(self, vector: list[float], k: int) -> list[tuple[Chunk, float]]:
        q = np.asarray(vector, dtype=np.float32)
        rows = self._all(
            f"SELECT {self._CHUNK}, 1 - (embedding <=> %(q)s) FROM chunks"
            ' WHERE embedding IS NOT NULL ORDER BY embedding <=> %(q)s, chunk_id COLLATE "C"'
            " LIMIT %(k)s",
            {"q": q, "k": k},
        )
        return [(self._chunk(r), float(r[8])) for r in rows]

    def search_entities(self, vector: list[float], k: int) -> list[tuple[Entity, float]]:
        q = np.asarray(vector, dtype=np.float32)
        rows = self._all(
            f"SELECT {self._ENTITY}, 1 - (embedding <=> %(q)s) FROM entities"
            ' WHERE embedding IS NOT NULL ORDER BY embedding <=> %(q)s, entity_id COLLATE "C"'
            " LIMIT %(k)s",
            {"q": q, "k": k},
        )
        return [(self._entity(r), float(r[7])) for r in rows]

    # ------------------------------------------------------------------ misc

    def stats(self) -> dict[str, int]:
        row = self._one(
            "SELECT (SELECT count(*) FROM documents), (SELECT count(*) FROM chunks), (SELECT count(*) FROM entities),"
            " (SELECT count(*) FROM relations), (SELECT count(*) FROM claims), (SELECT count(*) FROM communities),"
            " (SELECT count(*) FROM community_reports), revision, graph_revision, community_revision FROM graph_meta"
        )
        assert row is not None
        keys = (
            "documents",
            "chunks",
            "entities",
            "relations",
            "claims",
            "communities",
            "reports",
            "revision",
            "graph_revision",
            "community_revision",
        )
        return {k: int(v) for k, v in zip(keys, row, strict=True)}

    def ping(self) -> bool:
        try:
            with self.pool.connection(timeout=2.0) as conn:
                return conn.execute("SELECT 1").fetchone() == (1,)
        except Exception:
            return False

    def close(self) -> None:
        self.pool.close()

    def drop_schema(self) -> None:
        """Remove this store's schema (tests only)."""
        with self.pool.connection() as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(self.schema)))


__all__ = ["PostgresStore"]
