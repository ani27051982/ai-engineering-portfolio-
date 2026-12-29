# Author: Animesh Kumar Dubey

"""In-memory graph store with an optional JSON snapshot file.

The default store: no server needed. Every write is applied under a lock and, when a
snapshot path is configured, written to a temporary file and renamed over the snapshot,
so a reader never sees a half written file. Vector search is brute force cosine with
numpy, which is fine for thousands of rows.
"""

from __future__ import annotations

import json
import os
import threading
import uuid
from collections import defaultdict
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, replace
from pathlib import Path as FsPath
from typing import Any

import numpy as np

from ..embeddings import cosine_matrix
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
    Mention,
    Path,
    Relation,
)
from ..resolution import ResolvedGraph
from .base import PATH_LIMIT, enumerate_paths_in_memory

SNAPSHOT_VERSION = 1


class MemoryStore:
    backend = "memory"

    def __init__(self, snapshot_path: FsPath | str | None = None) -> None:
        self.snapshot_path = FsPath(snapshot_path) if snapshot_path else None
        self._lock = threading.RLock()
        self._graph_lock = threading.Lock()
        self._community_lock = threading.Lock()
        self.documents: dict[str, Document] = {}
        self.chunks: dict[str, Chunk] = {}
        self.extractions: dict[str, ChunkExtraction] = {}
        self._entities: dict[str, Entity] = {}
        self._relations: dict[str, Relation] = {}
        self.mentions: list[Mention] = []
        self.claims: list[Claim] = []
        self._communities: list[Community] = []
        self._reports: dict[str, CommunityReport] = {}
        self._runs: list[ExtractionRun] = []
        self._stats = IndexStats()
        self._revision = 0
        self._graph_revision = 0
        self._community_revision = 0
        self._index_revision = 0
        self._graph_index_revision = 0
        self._entity_embedder: str | None = None
        self._report_embedder: str | None = None
        self._revision_key = uuid.uuid4().hex
        self._chunk_matrix: tuple[list[str], np.ndarray] | None = None
        self._entity_matrix: tuple[list[str], np.ndarray] | None = None
        self._defer = 0
        self._dirty = False
        if self.snapshot_path and self.snapshot_path.exists():
            self._load()

    # ------------------------------------------------------------------ documents

    def upsert_document(self, doc: Document) -> str:
        with self._lock:
            current = self.documents.get(doc.doc_id)
            if current and current.content_hash == doc.content_hash:
                return "unchanged"
            doc.indexed_hash = current.indexed_hash if current else None
            self.documents[doc.doc_id] = doc
            self._save()
            return "updated" if current else "created"

    def get_document(self, doc_id: str) -> Document | None:
        with self._lock:
            return self.documents.get(doc_id)

    def list_documents(self) -> list[Document]:
        with self._lock:
            return [self.documents[k] for k in sorted(self.documents)]

    def delete_document(self, doc_id: str) -> bool:
        with self._lock:
            if doc_id not in self.documents:
                return False
            del self.documents[doc_id]
            for cid in [c for c, ch in self.chunks.items() if ch.doc_id == doc_id]:
                self.chunks.pop(cid, None)
                self.extractions.pop(cid, None)
            self._chunk_matrix = None
            self._index_revision += 1
            self._save()
            return True

    # ------------------------------------------------------------------ indexing

    def replace_document_index(
        self, doc_id: str, content_hash: str, chunks: list[Chunk], extractions: list[ChunkExtraction]
    ) -> bool:
        with self._lock:
            document = self.documents.get(doc_id)
            if document is None or document.content_hash != content_hash:
                return False
            for cid in [c for c, ch in self.chunks.items() if ch.doc_id == doc_id]:
                self.chunks.pop(cid, None)
                self.extractions.pop(cid, None)
            for chunk in chunks:
                self.chunks[chunk.chunk_id] = chunk
            for ext in extractions:
                self.extractions[ext.chunk_id] = ext
            document.indexed_hash = content_hash
            self._chunk_matrix = None
            self._index_revision += 1
            self._save()
            return True

    def set_chunk_embeddings(self, rows: list[tuple[str, str, list[float]]], embedder: str) -> None:
        with self._lock:
            for chunk_id, text, vector in rows:
                chunk = self.chunks.get(chunk_id)
                if chunk is not None and chunk.text == text:
                    self.chunks[chunk_id] = replace(chunk, embedding=vector, embedder=embedder)
            self._chunk_matrix = None
            self._save()

    def all_extractions(self) -> list[ChunkExtraction]:
        with self._lock:
            return [self.extractions[k] for k in sorted(self.extractions)]

    def all_chunks(self) -> list[Chunk]:
        with self._lock:
            return sorted(self.chunks.values(), key=lambda c: (c.doc_id, c.ordinal))

    def get_chunks(self, chunk_ids: Iterable[str]) -> dict[str, Chunk]:
        with self._lock:
            return {cid: self.chunks[cid] for cid in chunk_ids if cid in self.chunks}

    @contextmanager
    def graph_lock(self) -> Iterator[None]:
        with self._graph_lock:
            yield

    @contextmanager
    def community_lock(self) -> Iterator[None]:
        with self._community_lock:
            yield

    def replace_graph(
        self,
        graph: ResolvedGraph,
        stats: IndexStats,
        *,
        index_revision: int | None = None,
        embedder: str | None = None,
    ) -> int:
        with self._lock:
            self._entities = {e.entity_id: e for e in graph.entities}
            self._relations = {r.relation_id: r for r in graph.relations}
            self.mentions = list(graph.mentions)
            self.claims = list(graph.claims)
            self._stats = stats
            self._entity_matrix = None
            self._revision += 1
            self._graph_revision = self._revision
            if index_revision is not None:
                self._graph_index_revision = index_revision
            self._entity_embedder = embedder
            self._revision_key = uuid.uuid4().hex
            self._save()
            return self._graph_revision

    def replace_communities(
        self,
        communities: list[Community],
        reports: list[CommunityReport],
        graph_revision: int,
        *,
        embedder: str | None = None,
    ) -> int:
        with self._lock:
            self._communities = list(communities)
            self._reports = {r.community_id: r for r in reports}
            self._revision += 1
            self._community_revision = graph_revision
            self._report_embedder = embedder
            self._revision_key = uuid.uuid4().hex
            self._save()
            return self._revision

    def record_run(self, run: ExtractionRun) -> None:
        with self._lock:
            self._runs = [r for r in self._runs if r.run_id != run.run_id] + [run]
            self._runs = self._runs[-200:]
            self._save()

    def runs(self, limit: int = 20) -> list[ExtractionRun]:
        with self._lock:
            return list(reversed(self._runs))[:limit]

    # ------------------------------------------------------------------ revisions

    def revision(self) -> int:
        return self._revision

    def graph_revision(self) -> int:
        return self._graph_revision

    def community_revision(self) -> int:
        return self._community_revision

    def revision_key(self) -> str:
        return f"{self._revision_key}-{self._revision}"

    def index_state(self) -> IndexState:
        with self._lock:
            return IndexState(
                self._index_revision,
                self._graph_index_revision,
                self._graph_revision,
                self._community_revision,
                self._entity_embedder,
                self._report_embedder,
            )

    def index_stats(self) -> IndexStats:
        return self._stats

    # ------------------------------------------------------------------ graph reads

    def entities(self) -> list[Entity]:
        with self._lock:
            return [self._entities[k] for k in sorted(self._entities)]

    def get_entities(self, entity_ids: Iterable[str]) -> dict[str, Entity]:
        with self._lock:
            return {e: self._entities[e] for e in entity_ids if e in self._entities}

    def relations(self) -> list[Relation]:
        with self._lock:
            return [self._relations[k] for k in sorted(self._relations)]

    def get_relations(self, relation_ids: Iterable[str]) -> dict[str, Relation]:
        with self._lock:
            return {r: self._relations[r] for r in relation_ids if r in self._relations}

    def relations_of(self, entity_id: str) -> list[Relation]:
        with self._lock:
            return [r for r in self.relations() if entity_id in (r.source_id, r.target_id)]

    def claims_for(self, entity_ids: Iterable[str]) -> list[Claim]:
        wanted = set(entity_ids)
        with self._lock:
            return [c for c in self.claims if c.entity_id in wanted]

    def all_claims(self) -> list[Claim]:
        with self._lock:
            return list(self.claims)

    def chunk_ids_for_entities(self, entity_ids: Iterable[str]) -> dict[str, list[str]]:
        wanted = set(entity_ids)
        result: dict[str, list[str]] = defaultdict(list)
        with self._lock:
            for mention in self.mentions:
                if mention.entity_id in wanted:
                    result[mention.entity_id].append(mention.chunk_id)
        return {k: sorted(v) for k, v in result.items()}

    def enumerate_paths(self, seeds: list[str], max_hops: int, limit: int = PATH_LIMIT) -> list[Path]:
        return enumerate_paths_in_memory(self.relations(), seeds, max_hops, limit)

    def communities(self, level: int | None = None) -> list[Community]:
        with self._lock:
            return [c for c in self._communities if level is None or c.level == level]

    def reports(self, level: int | None = None) -> list[CommunityReport]:
        with self._lock:
            ordered = [self._reports[c.community_id] for c in self._communities if c.community_id in self._reports]
            return [r for r in ordered if level is None or r.level == level]

    # ------------------------------------------------------------------ vector search

    def search_chunks(self, vector: list[float], k: int) -> list[tuple[Chunk, float]]:
        with self._lock:
            if self._chunk_matrix is None or self._chunk_matrix[1].shape[1] != len(vector):
                # vectors of another length (EMBEDDING_DIM changed) wait for the next index run
                rows = [c for c in self.all_chunks() if c.embedding is not None and len(c.embedding) == len(vector)]
                ids = [c.chunk_id for c in rows]
                matrix = np.array([c.embedding for c in rows], dtype=np.float64).reshape(len(rows), len(vector))
                self._chunk_matrix = (ids, matrix)
            ids, matrix = self._chunk_matrix
            scores = cosine_matrix(vector, matrix)
            order = sorted(range(len(ids)), key=lambda i: (-scores[i], ids[i]))[:k]
            return [(self.chunks[ids[i]], float(scores[i])) for i in order]

    def search_entities(self, vector: list[float], k: int) -> list[tuple[Entity, float]]:
        with self._lock:
            if self._entity_matrix is None or self._entity_matrix[1].shape[1] != len(vector):
                rows = [e for e in self.entities() if e.embedding is not None and len(e.embedding) == len(vector)]
                ids = [e.entity_id for e in rows]
                matrix = np.array([e.embedding for e in rows], dtype=np.float64).reshape(len(rows), len(vector))
                self._entity_matrix = (ids, matrix)
            ids, matrix = self._entity_matrix
            scores = cosine_matrix(vector, matrix)
            order = sorted(range(len(ids)), key=lambda i: (-scores[i], ids[i]))[:k]
            return [(self._entities[ids[i]], float(scores[i])) for i in order]

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "documents": len(self.documents),
                "chunks": len(self.chunks),
                "entities": len(self._entities),
                "relations": len(self._relations),
                "claims": len(self.claims),
                "communities": len(self._communities),
                "reports": len(self._reports),
                "revision": self._revision,
                "graph_revision": self._graph_revision,
                "community_revision": self._community_revision,
            }

    def ping(self) -> bool:
        return True

    def close(self) -> None:
        return None

    # ------------------------------------------------------------------ snapshot

    @contextmanager
    def batch(self) -> Iterator[None]:
        """Defer snapshot writes until the batch ends (one write per index run). The store stays
        readable meanwhile: the lock is held only for each single change. When two runs overlap, each
        writes at its own end, so an upload that was answered does not wait for a longer run."""
        with self._lock:
            self._defer += 1
        try:
            yield
        finally:
            with self._lock:
                self._defer -= 1
                if self._dirty:
                    self._write()

    def _save(self) -> None:
        if not self.snapshot_path:
            return
        if self._defer:
            self._dirty = True
            return
        self._write()

    def _write(self) -> None:
        assert self.snapshot_path is not None
        self._dirty = False
        data: dict[str, Any] = {
            "version": SNAPSHOT_VERSION,
            "revision": self._revision,
            "graph_revision": self._graph_revision,
            "community_revision": self._community_revision,
            "index_revision": self._index_revision,
            "graph_index_revision": self._graph_index_revision,
            "entity_embedder": self._entity_embedder,
            "report_embedder": self._report_embedder,
            "revision_key": self._revision_key,
            "documents": [asdict(d) for d in self.list_documents()],
            "chunks": [asdict(c) for c in self.all_chunks()],
            "extractions": [_extraction_to_dict(e) for e in self.all_extractions()],
            "entities": [asdict(e) for e in self.entities()],
            "relations": [asdict(r) for r in self.relations()],
            "mentions": [asdict(m) for m in self.mentions],
            "claims": [asdict(c) for c in self.claims],
            "communities": [asdict(c) for c in self._communities],
            "reports": [asdict(r) for r in self._reports.values()],
            "runs": [asdict(r) for r in self._runs],
            "stats": asdict(self._stats),
        }
        self.snapshot_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.snapshot_path.with_suffix(self.snapshot_path.suffix + ".tmp")
        tmp.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, self.snapshot_path)

    def _load(self) -> None:
        assert self.snapshot_path is not None
        data = json.loads(self.snapshot_path.read_text(encoding="utf-8"))
        if data.get("version") != SNAPSHOT_VERSION:
            raise ValueError(f"snapshot {self.snapshot_path} has an unsupported version")
        self._revision = data["revision"]
        self._graph_revision = data["graph_revision"]
        self._community_revision = data["community_revision"]
        # A snapshot of the previous version has none of these: it counts as stale, so the next
        # index run rebuilds the graph once.
        self._index_revision = data.get("index_revision", 1 if self._revision else 0)
        self._graph_index_revision = data.get("graph_index_revision", 0)
        self._entity_embedder = data.get("entity_embedder")
        self._report_embedder = data.get("report_embedder")
        self._revision_key = data.get("revision_key", self._revision_key)
        self.documents = {d["doc_id"]: Document(**d) for d in data["documents"]}
        self.chunks = {c["chunk_id"]: Chunk(**c) for c in data["chunks"]}
        self.extractions = {e["chunk_id"]: _extraction_from_dict(e) for e in data["extractions"]}
        self._entities = {e["entity_id"]: Entity(**e) for e in data["entities"]}
        self._relations = {r["relation_id"]: Relation(**r) for r in data["relations"]}
        self.mentions = [Mention(**m) for m in data["mentions"]]
        self.claims = [Claim(**c) for c in data["claims"]]
        self._communities = [Community(**c) for c in data["communities"]]
        self._reports = {}
        for r in data["reports"]:
            r["findings"] = [Finding(**f) for f in r["findings"]]
            self._reports[r["community_id"]] = CommunityReport(**r)
        self._runs = [ExtractionRun(**r) for r in data["runs"]]
        self._stats = IndexStats(**data["stats"])


def _extraction_to_dict(ext: ChunkExtraction) -> dict[str, Any]:
    data = asdict(ext)
    data["output"] = ext.output.model_dump()
    return data


def _extraction_from_dict(data: dict[str, Any]) -> ChunkExtraction:
    data = dict(data)
    data["output"] = ExtractionOutput.model_validate(data["output"])
    return ChunkExtraction(**data)
