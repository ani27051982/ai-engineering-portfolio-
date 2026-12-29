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

A run may stop anywhere: the store knows when its chunks are newer than the graph, or the
graph newer than the communities, and the next run (or the retry of a Kafka record) does the
missing step. Extraction of different documents may run side by side; graph rebuilds take
turns, and so do community rebuilds.
"""

from __future__ import annotations

import logging
import uuid
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

from .chunking import chunk_document, make_document
from .community import detect_communities
from .config import Settings
from .embeddings import Embedder
from .extraction import Extractor
from .llm.base import UsageMeter
from .llm.factory import fresh_replies
from .models import Chunk, Document, Entity, ExtractionRun, IndexStats
from .outage import is_outage
from .reports import Reporter, report_inputs
from .resolution import resolve
from .store.base import GraphStore
from .text import tokenize

logger = logging.getLogger(__name__)

EMBED_AGAIN_BATCH = 256


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def load_corpus(directory: Path) -> list[Document]:
    paths = sorted(directory.glob("*.md"))
    if not paths:
        raise FileNotFoundError(f"no *.md documents in {directory}")
    docs = []
    for path in paths:
        try:
            docs.append(make_document(path.read_text(encoding="utf-8"), source=path.name))
        except ValueError as exc:
            raise ValueError(f"{path}: {exc}") from exc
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

    def index(
        self, docs: list[Document], *, full: bool = False, prune: bool = False, only: str | None = None
    ) -> ExtractionRun:
        """Store ``docs`` and index what changed (everything with ``full``, one document with
        ``only``). With ``prune``, stored documents that are not in ``docs`` are deleted.

        A document whose extraction fails stays pending and is listed in ``run.failures``; the
        others are indexed. An outage of the store or of the model provider ends the run."""
        if prune and not docs:
            raise ValueError("refusing to prune with an empty document list: it would delete every stored document")
        with self._run("full" if full else "incremental", full) as run:
            batch = getattr(self.store, "batch", None)
            with batch() if batch else nullcontext():
                for doc in docs:
                    self.store.upsert_document(doc)
                if prune:
                    keep = {d.doc_id for d in docs}
                    for stored in self.store.list_documents():
                        if stored.doc_id not in keep and self.store.delete_document(stored.doc_id):
                            run.docs_deleted += 1
                stored_docs = [d for d in self.store.list_documents() if only is None or d.doc_id == only]
                run.docs_seen = len(stored_docs)
                targets = [d for d in stored_docs if full or d.indexed_hash != d.content_hash]
                error = self._extract_all(targets, run)
                run.graph_revision = self.rebuild_graph(force=full)
                if full or self.store.index_state().communities_stale:
                    self.rebuild_communities(run, force=full, full=full)
                if error is not None and len(run.failures) == len(targets):
                    raise error  # nothing worked: a wrong key or setting, not one bad document
        return run

    def index_document(self, doc_id: str) -> ExtractionRun:
        """Index one stored document and rebuild the graph (used by the Kafka worker).
        Communities are left to the debounced community consumer."""
        with self._run("document") as run:
            doc = self.store.get_document(doc_id)
            if doc is None:
                raise LookupError(f"document {doc_id} is not stored")
            run.docs_seen = 1
            if doc.indexed_hash != doc.content_hash:
                self.extract_document(doc, run)
            # also when the document is unchanged: an earlier attempt may have stored the
            # chunks and then failed before the graph was rebuilt
            run.graph_revision = self.rebuild_graph(force=False)
        return run

    # ------------------------------------------------------------------ steps

    def _extract_all(self, targets: list[Document], run: ExtractionRun) -> Exception | None:
        """Extracts each document; returns the last error of the documents that failed."""
        error: Exception | None = None
        for doc in targets:
            try:
                self.extract_document(doc, run)
            except Exception as exc:
                if is_outage(exc):
                    raise
                logger.exception("document %s failed and stays pending", doc.doc_id)
                run.failures.append(f"{doc.doc_id}: {str(exc)[:300]}")
                error = exc
        return error

    def extract_document(self, doc: Document, run: ExtractionRun) -> None:
        chunks = chunk_document(doc, self.settings.chunk_max_tokens)
        vectors = self.embedder.embed([c.text for c in chunks]) if chunks else []
        for chunk, vector in zip(chunks, vectors, strict=True):
            chunk.embedding = vector
            chunk.embedder = self.embedder.name
        extractions = [self.extractor.extract(chunk, doc) for chunk in chunks]
        for ext in extractions:
            if ext.status == "ok":
                run.chunks_extracted += 1
            else:
                run.chunks_skipped += 1
        if not self.store.replace_document_index(doc.doc_id, doc.content_hash, chunks, extractions):
            logger.info("%s changed or was deleted while it was extracted; left to its newer upload", doc.doc_id)
            return
        run.docs_extracted += 1
        logger.info("extracted %s: %d chunks", doc.doc_id, len(chunks))

    def rebuild_graph(self, *, force: bool = True) -> int:
        """Rebuild the graph from the stored extractions; returns the graph revision. Without
        ``force``, only when chunks changed since the last rebuild (also one that another
        process finished while this one waited) or another embedder made the vectors."""
        if not force and self._graph_is_current():
            return self.store.graph_revision()
        with self.store.graph_lock():
            if not force and self._graph_is_current():
                return self.store.graph_revision()
            state = self.store.index_state()  # read before the extractions: what comes later is stale again
            extractions = [e for e in self.store.all_extractions() if e.status == "ok"]
            graph = resolve(extractions, self.embedder, self.settings.resolution_similarity)
            previous = {}
            if state.entity_embedder == self.embedder.name:
                previous = {(e.entity_id, _entity_text(e)): e.embedding for e in self.store.entities()}
            missing = [e for e in graph.entities if (e.entity_id, _entity_text(e)) not in previous]
            vectors = self.embedder.embed([_entity_text(e) for e in missing]) if missing else []
            fresh = {e.entity_id: v for e, v in zip(missing, vectors, strict=True)}
            for ent in graph.entities:
                ent.embedding = fresh.get(ent.entity_id) or previous.get((ent.entity_id, _entity_text(ent)))
            chunks = self.store.all_chunks()
            self._embed_again([c for c in chunks if c.embedder != self.embedder.name])
            df: Counter[str] = Counter()
            for chunk in chunks:
                df.update(set(tokenize(chunk.text)))
            revision = self.store.replace_graph(
                graph,
                IndexStats(n_chunks=len(chunks), df=dict(df)),
                index_revision=state.index_revision,
                embedder=self.embedder.name,
            )
            logger.info(
                "graph revision %d: %d entities, %d relations, %d claims, %d merges",
                revision,
                len(graph.entities),
                len(graph.relations),
                len(graph.claims),
                len(graph.merges),
            )
            return revision

    def _graph_is_current(self) -> bool:
        state = self.store.index_state()
        return state.graph_revision > 0 and not state.graph_stale and state.entity_embedder == self.embedder.name

    def _embed_again(self, chunks: list[Chunk]) -> None:
        """Vectors of another embedder cannot be compared with this one's question vectors."""
        if not chunks:
            return
        logger.info("embedding %d chunks again with %s", len(chunks), self.embedder.name)
        # stored in parts: a run that stops goes on from there, and no upload waits long for a row
        for start in range(0, len(chunks), EMBED_AGAIN_BATCH):
            part = chunks[start : start + EMBED_AGAIN_BATCH]
            vectors = self.embedder.embed([c.text for c in part])
            rows = [(c.chunk_id, c.text, v) for c, v in zip(part, vectors, strict=True)]
            self.store.set_chunk_embeddings(rows, self.embedder.name)

    def rebuild_communities(self, run: ExtractionRun | None = None, *, force: bool = True, full: bool = False) -> int:
        """Detect the communities of the current graph and write their reports. Without
        ``force`` nothing happens when another run did it while this one waited."""
        with self.store.community_lock():
            state = self.store.index_state()
            if not force and not state.communities_stale:
                return self.store.revision()
            entities = self.store.entities()
            relations = self.store.relations()
            claims = self.store.all_claims()
            communities, hierarchy = detect_communities(
                [e.entity_id for e in entities],
                relations,
                self.settings.community_resolution,
                self.settings.community_seed,
            )
            # a full run also asks again for reports that fell back to the extractive reporter
            existing = {r.input_hash: r for r in self.store.reports() if not full or r.generator == self.reporter.name}
            same_embedder = state.report_embedder == self.embedder.name
            reports = []
            to_embed = []
            for item in report_inputs(communities, entities, relations, claims):
                key = item.input_hash(self.reporter.name)
                if key in existing:
                    old = existing[key]
                    report = replace(old, community_id=item.community.community_id, level=item.community.level)
                    if run:
                        run.reports_reused += 1
                else:
                    report = self.reporter.report(item)
                    if run:
                        run.reports_generated += 1
                reports.append(report)
                if key not in existing or not same_embedder:
                    to_embed.append(report)
            if to_embed:
                vectors = self.embedder.embed([r.text() for r in to_embed])
                for report, vector in zip(to_embed, vectors, strict=True):
                    report.embedding = vector
            revision = self.store.replace_communities(
                communities, reports, state.graph_revision, embedder=self.embedder.name
            )
            logger.info(
                "communities for graph revision %d: %d levels, %d communities, modularity %s",
                state.graph_revision,
                len(hierarchy.levels),
                len(communities),
                [round(q, 3) for q in hierarchy.modularity],
            )
            return revision

    # ------------------------------------------------------------------ helpers

    @contextmanager
    def _run(self, mode: str, full: bool = False) -> Iterator[ExtractionRun]:
        """Records the run with its outcome and the tokens of its own model calls."""
        run = ExtractionRun(
            run_id=uuid.uuid4().hex,
            mode=mode,
            extractor=self.extractor.name,
            prompt_version=self.extractor.prompt_version,
            started_at=now_iso(),
        )
        with self.meter.scope() as meter, fresh_replies(full):
            try:
                yield run
                run.status = "partial" if run.failures else "succeeded"
            except Exception:
                run.status = "failed"
                raise
            finally:
                usage = meter.snapshot()
                run.llm_calls = int(usage["llm_calls"])
                run.prompt_tokens = int(usage["prompt_tokens"])
                run.completion_tokens = int(usage["completion_tokens"])
                run.cost_usd = float(usage["cost_usd"])
                run.finished_at = now_iso()
                try:
                    self.store.record_run(run)
                except Exception:  # recording must not hide the original error
                    logger.exception("could not record extraction run %s", run.run_id)


def _entity_text(entity: Entity) -> str:
    return f"{entity.name} ({entity.type}): {entity.description}"
