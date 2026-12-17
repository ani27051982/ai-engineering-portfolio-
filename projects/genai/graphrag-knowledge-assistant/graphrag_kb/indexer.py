# Author: Animesh Kumar Dubey

"""The indexing pipeline.

    documents -> chunks -> extraction (LLM or stand-in, per chunk, validated)
              -> entity resolution -> graph (entities, relations, claims, mentions)
              -> communities (Louvain, hierarchical) -> community reports -> embeddings

Incremental by content hash: a document whose SHA-256 equals the hash it was last
indexed with is not chunked or extracted again. The validated extraction of every chunk
is stored, so resolution and the graph are rebuilt from stored extractions without any
model call, and a community whose report input did not change keeps its report. Model
calls are therefore spent only on changed documents and changed communities.
"""

from __future__ import annotations

import logging
import uuid
from collections import Counter
from contextlib import nullcontext
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

from .chunking import chunk_document, make_document
from .community import detect_communities
from .config import Settings
from .embeddings import Embedder
from .extraction import Extractor
from .llm.base import UsageMeter
from .models import Document, Entity, ExtractionRun, IndexStats
from .reports import Reporter, report_inputs
from .resolution import resolve
from .store.base import GraphStore
from .text import tokenize

logger = logging.getLogger(__name__)


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def load_corpus(directory: Path) -> list[Document]:
    docs = []
    for path in sorted(directory.glob("*.md")):
        docs.append(make_document(path.read_text(encoding="utf-8"), source=path.name))
    return docs


@dataclass
class Indexer:
    store: GraphStore
    extractor: Extractor
    embedder: Embedder
    reporter: Reporter
    settings: Settings
    meter: UsageMeter

    # ------------------------------------------------------------------ runs

    def index(self, docs: list[Document], *, full: bool = False, prune: bool = False) -> ExtractionRun:
        """Store ``docs`` and index what changed (everything with ``full``). With
        ``prune``, stored documents that are not in ``docs`` are deleted."""
        run = self._new_run("full" if full else "incremental")
        before = self.meter.snapshot()
        batch = getattr(self.store, "batch", None)
        try:
            with batch() if batch else nullcontext():
                for doc in docs:
                    self.store.upsert_document(doc)
                if prune:
                    keep = {d.doc_id for d in docs}
                    for stored in self.store.list_documents():
                        if stored.doc_id not in keep:
                            self.store.delete_document(stored.doc_id)
                            run.docs_extracted += 1  # a removal changes the graph too
                stored_docs = self.store.list_documents()
                run.docs_seen = len(stored_docs)
                targets = [d for d in stored_docs if full or d.indexed_hash != d.content_hash]
                for doc in targets:
                    self.extract_document(doc, run)
                if targets or run.docs_extracted or full or self.store.graph_revision() == 0:
                    run.graph_revision = self.rebuild_graph()
                    self.rebuild_communities(run)
                else:
                    run.graph_revision = self.store.graph_revision()
            run.status = "succeeded"
        except Exception:
            run.status = "failed"
            raise
        finally:
            self._finish(run, before)
        return run

    def index_document(self, doc_id: str) -> ExtractionRun:
        """Index one stored document and rebuild the graph (used by the Kafka worker).
        Communities are left to the debounced community consumer."""
        run = self._new_run("document")
        before = self.meter.snapshot()
        try:
            doc = self.store.get_document(doc_id)
            if doc is None:
                raise LookupError(f"document {doc_id} is not stored")
            run.docs_seen = 1
            if doc.indexed_hash != doc.content_hash:
                self.extract_document(doc, run)
                run.graph_revision = self.rebuild_graph()
            else:
                run.graph_revision = self.store.graph_revision()
            run.status = "succeeded"
        except Exception:
            run.status = "failed"
            raise
        finally:
            self._finish(run, before)
        return run

    # ------------------------------------------------------------------ steps

    def extract_document(self, doc: Document, run: ExtractionRun) -> None:
        chunks = chunk_document(doc, self.settings.chunk_max_tokens)
        vectors = self.embedder.embed([c.text for c in chunks]) if chunks else []
        for chunk, vector in zip(chunks, vectors, strict=True):
            chunk.embedding = vector
        extractions = [self.extractor.extract(chunk, doc) for chunk in chunks]
        for ext in extractions:
            if ext.status == "ok":
                run.chunks_extracted += 1
            else:
                run.chunks_skipped += 1
        self.store.replace_document_index(doc.doc_id, doc.content_hash, chunks, extractions)
        run.docs_extracted += 1
        logger.info("extracted %s: %d chunks", doc.doc_id, len(chunks))

    def rebuild_graph(self) -> int:
        with self.store.graph_lock():
            extractions = [e for e in self.store.all_extractions() if e.status == "ok"]
            graph = resolve(extractions, self.embedder, self.settings.resolution_similarity)
            previous = {(e.entity_id, _entity_text(e)): e.embedding for e in self.store.entities()}
            missing = [e for e in graph.entities if (e.entity_id, _entity_text(e)) not in previous]
            vectors = self.embedder.embed([_entity_text(e) for e in missing]) if missing else []
            fresh = {e.entity_id: v for e, v in zip(missing, vectors, strict=True)}
            for ent in graph.entities:
                ent.embedding = fresh.get(ent.entity_id) or previous.get((ent.entity_id, _entity_text(ent)))
            chunks = self.store.all_chunks()
            df: Counter[str] = Counter()
            for chunk in chunks:
                df.update(set(tokenize(chunk.text)))
            revision = self.store.replace_graph(graph, IndexStats(n_chunks=len(chunks), df=dict(df)))
            logger.info(
                "graph revision %d: %d entities, %d relations, %d claims, %d merges",
                revision,
                len(graph.entities),
                len(graph.relations),
                len(graph.claims),
                len(graph.merges),
            )
            return revision

    def rebuild_communities(self, run: ExtractionRun | None = None) -> int:
        graph_revision = self.store.graph_revision()
        entities = self.store.entities()
        relations = self.store.relations()
        claims = self.store.all_claims()
        communities, hierarchy = detect_communities(
            [e.entity_id for e in entities], relations, self.settings.community_resolution, self.settings.community_seed
        )
        existing = {r.input_hash: r for r in self.store.reports()}
        reports = []
        new_reports = []
        for item in report_inputs(communities, entities, relations, claims):
            key = item.input_hash(self.reporter.name)
            if key in existing:
                old = existing[key]
                reports.append(replace(old, community_id=item.community.community_id, level=item.community.level))
                if run:
                    run.reports_reused += 1
            else:
                report = self.reporter.report(item)
                reports.append(report)
                new_reports.append(report)
                if run:
                    run.reports_generated += 1
        if new_reports:
            vectors = self.embedder.embed([r.text() for r in new_reports])
            for report, vector in zip(new_reports, vectors, strict=True):
                report.embedding = vector
        revision = self.store.replace_communities(communities, reports, graph_revision)
        logger.info(
            "communities for graph revision %d: %d levels, %d communities, modularity %s",
            graph_revision,
            len(hierarchy.levels),
            len(communities),
            [round(q, 3) for q in hierarchy.modularity],
        )
        return revision

    # ------------------------------------------------------------------ helpers

    def _new_run(self, mode: str) -> ExtractionRun:
        return ExtractionRun(
            run_id=uuid.uuid4().hex,
            mode=mode,
            extractor=self.extractor.name,
            prompt_version=self.extractor.prompt_version,
            started_at=now_iso(),
        )

    def _finish(self, run: ExtractionRun, before: dict[str, float | int]) -> None:
        delta = self.meter.delta_since(before)
        run.llm_calls = int(delta["llm_calls"])
        run.prompt_tokens = int(delta["prompt_tokens"])
        run.completion_tokens = int(delta["completion_tokens"])
        run.cost_usd = float(delta["cost_usd"])
        run.finished_at = now_iso()
        try:
            self.store.record_run(run)
        except Exception:  # recording must not hide the original error
            logger.exception("could not record extraction run %s", run.run_id)


def _entity_text(entity: Entity) -> str:
    return f"{entity.name} ({entity.type}): {entity.description}"
