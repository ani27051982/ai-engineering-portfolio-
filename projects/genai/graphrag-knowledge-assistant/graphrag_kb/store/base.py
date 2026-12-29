# Author: Animesh Kumar Dubey

"""The store interface shared by the in-memory and the Postgres implementation."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from contextlib import AbstractContextManager
from typing import Protocol

from ..models import (
    Chunk,
    ChunkExtraction,
    Claim,
    Community,
    CommunityReport,
    Document,
    Entity,
    ExtractionRun,
    IndexState,
    IndexStats,
    Path,
    Relation,
)
from ..resolution import ResolvedGraph

PATH_LIMIT = 5000


class GraphStore(Protocol):
    backend: str

    # documents
    def upsert_document(self, doc: Document) -> str: ...
    def get_document(self, doc_id: str) -> Document | None: ...
    def list_documents(self) -> list[Document]: ...
    def delete_document(self, doc_id: str) -> bool: ...

    # indexing
    def replace_document_index(
        self, doc_id: str, content_hash: str, chunks: list[Chunk], extractions: list[ChunkExtraction]
    ) -> bool:
        """Replace a document's chunks and mark the graph stale, in one step. False, with
        nothing changed, when the stored document is no longer at ``content_hash``."""
        ...

    def set_chunk_embeddings(self, rows: list[tuple[str, str, list[float]]], embedder: str) -> None:
        """New vectors for ``(chunk_id, text, vector)``; a chunk whose text changed is skipped."""
        ...

    def all_extractions(self) -> list[ChunkExtraction]: ...
    def all_chunks(self) -> list[Chunk]: ...
    def get_chunks(self, chunk_ids: Iterable[str]) -> dict[str, Chunk]: ...
    def graph_lock(self) -> AbstractContextManager[None]: ...
    def community_lock(self) -> AbstractContextManager[None]: ...
    def replace_graph(
        self,
        graph: ResolvedGraph,
        stats: IndexStats,
        *,
        index_revision: int | None = None,
        embedder: str | None = None,
    ) -> int: ...
    def replace_communities(
        self,
        communities: list[Community],
        reports: list[CommunityReport],
        graph_revision: int,
        *,
        embedder: str | None = None,
    ) -> int: ...
    def record_run(self, run: ExtractionRun) -> None: ...
    def runs(self, limit: int = 20) -> list[ExtractionRun]: ...

    # revisions
    def revision(self) -> int: ...
    def graph_revision(self) -> int: ...
    def community_revision(self) -> int: ...
    def revision_key(self) -> str: ...
    def index_state(self) -> IndexState: ...
    def index_stats(self) -> IndexStats: ...

    # graph reads
    def entities(self) -> list[Entity]: ...
    def get_entities(self, entity_ids: Iterable[str]) -> dict[str, Entity]: ...
    def relations(self) -> list[Relation]: ...
    def get_relations(self, relation_ids: Iterable[str]) -> dict[str, Relation]: ...
    def relations_of(self, entity_id: str) -> list[Relation]: ...
    def claims_for(self, entity_ids: Iterable[str]) -> list[Claim]: ...
    def all_claims(self) -> list[Claim]: ...
    def chunk_ids_for_entities(self, entity_ids: Iterable[str]) -> dict[str, list[str]]: ...
    def enumerate_paths(self, seeds: list[str], max_hops: int, limit: int = PATH_LIMIT) -> list[Path]: ...
    def communities(self, level: int | None = None) -> list[Community]: ...
    def reports(self, level: int | None = None) -> list[CommunityReport]: ...

    # vector search
    def search_chunks(self, vector: list[float], k: int) -> list[tuple[Chunk, float]]: ...
    def search_entities(self, vector: list[float], k: int) -> list[tuple[Entity, float]]: ...

    def stats(self) -> dict[str, int]: ...
    def ping(self) -> bool: ...
    def close(self) -> None: ...


def path_sort_key(path: Path) -> tuple[int, str, str]:
    return (len(path.relation_ids), ",".join(path.entity_ids), ",".join(path.relation_ids))


def enumerate_paths_in_memory(
    relations: Iterable[Relation], seeds: list[str], max_hops: int, limit: int = PATH_LIMIT
) -> list[Path]:
    """Every simple path of 1..max_hops relations that starts at a seed, edges walked in
    either direction. Ordered by length, then entity ids, then relation ids, which is the
    order the Postgres recursive CTE returns, so both stores give the same list."""
    adjacency: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for rel in relations:
        adjacency[rel.source_id].append((rel.relation_id, rel.target_id))
        adjacency[rel.target_id].append((rel.relation_id, rel.source_id))
    paths: list[Path] = []
    frontier = [((seed,), ()) for seed in dict.fromkeys(seeds)]
    for _ in range(max_hops):
        next_frontier = []
        for entity_ids, relation_ids in frontier:
            for rid, other in adjacency.get(entity_ids[-1], []):
                if other in entity_ids:
                    continue
                item = ((*entity_ids, other), (*relation_ids, rid))
                next_frontier.append(item)
                paths.append(Path(*item))
        frontier = next_frontier
    paths.sort(key=path_sort_key)
    return paths[:limit]
