# The assistant service: ingestion into the store and the index, hybrid search, and the ask
# pipeline (guards, retrieval, evidence gate, generation, citation check, audit, events).
#
# Author: Animesh Kumar Dubey

"""``Assistant`` ties the parts together; the HTTP API, the CLI and the evaluation all use it.

The ask pipeline, in order (the first refusal wins, see data/SPEC.md):

1. personal data in the question -> ``PII_DETECTED`` (nothing retrieved, cached or echoed)
2. legal advice or a decision on a specific case -> ``REQUIRES_PROFESSIONAL_ADVICE``
3. no regulated payments term in the question -> ``OUT_OF_SCOPE``
4. retrieval over the versions in force on ``as_of``; the best idf weighted term support of the
   top 3 chunks below ``MIN_SUPPORT`` -> ``NO_EVIDENCE``
5. generation; the citation checker removes sentences that cite nothing, cite a chunk that was
   not retrieved, or are not supported by the chunk they cite, and drops the markers of a kept
   sentence that name no supporting chunk; nothing left, or no usable reply from the model ->
   ``UNSUPPORTED_ANSWER``

Every request, answered, refused or failed, gets an audit record and (with Kafka) an
``answers.v1`` event written in the same transaction as the audit row (transactional outbox).
Only an unreachable database leaves no record, and then no answer either.
"""

from __future__ import annotations

import copy
import hashlib
import logging
import threading
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import numpy as np

from .citations import AnswerSentence, best_quote, check_sentences, format_marker
from .config import ASK_K, Settings
from .corpus import CorpusError, Document, corpus_version, in_force, load_corpus, parse_document
from .embeddings import Embedder, EmbeddingError, build_embedder, embed_query
from .generate import build_generator
from .guard import asks_for_advice, detect_pii, in_scope
from .logs import request_id_var
from .metrics import Metrics
from .retrieval import MODES, Hit, InMemoryIndex, StaleIndexError
from .store import EmbedderMismatchError, Event, MemoryStore, Store, new_request_id, open_store
from .text import unstorable

log = logging.getLogger("regrag.assistant")

REFUSAL_REASONS = ("NO_EVIDENCE", "OUT_OF_SCOPE", "REQUIRES_PROFESSIONAL_ADVICE", "PII_DETECTED",
                   "UNSUPPORTED_ANSWER")

# What the user sees for each refusal. None of them repeats the question.
REFUSAL_TEXT = {
    "PII_DETECTED": "I can't process this question because it contains personal data. "
                    "Please remove card numbers, email addresses, phone numbers or ID numbers and ask again.",
    "REQUIRES_PROFESSIONAL_ADVICE": "This needs a decision or advice from a qualified person, such as the "
                                    "Compliance team or Legal. I can only quote what the policies say.",
    "OUT_OF_SCOPE": "This question is outside the scope of Northwind Payments policies and procedures.",
    "NO_EVIDENCE": "The policies in force do not contain enough evidence to answer this question.",
    "UNSUPPORTED_ANSWER": "I could not produce an answer that is supported by the cited policy text.",
}

# UNSUPPORTED_ANSWER when the model, not the citation check, is the reason
MODEL_FAILURE_TEXT = ("The model that writes the answers could not be reached or its reply could not be used. "
                      "Please try again later.")
FAILURE_TEXT = "The question could not be answered because a part of the service failed. Please try again later."
RANKING_NOTE = "The embedding service could not be reached; these results are ranked by keywords only."
MIN_YEAR = 1900  # and at most 9999, the largest year a date can hold
MAX_VERSION = 40  # characters of a version or a section number in an uploaded document
EMBED_BATCH = 128  # texts per embedding request; the providers limit the size of one request


class AssistantError(ValueError):
    """A bad request (unknown mode, bad date, unparseable upload)."""


class ConflictError(AssistantError):
    """The request is fine, but not for the corpus as it is stored now."""


class UnavailableError(RuntimeError):
    """A service that this request cannot do without did not answer."""


def today() -> date:
    """The current date in UTC: a document version takes effect at 00:00 UTC."""
    return datetime.now(UTC).date()


def parse_as_of(value: str | date | None) -> date:
    if value is None or value == "":
        return today()
    if not isinstance(value, date):
        try:
            value = date.fromisoformat(value)
        except ValueError:
            raise AssistantError("as_of must be YYYY-MM-DD") from None
    if value.year < MIN_YEAR:
        raise AssistantError(f"as_of must be in the years {MIN_YEAR} to 9999")
    return value


def _check_text(name: str, text: str) -> None:
    problem = unstorable(text)
    if problem:
        raise AssistantError(f"the {name} contains {problem}")


def _ms(t0: float) -> float:
    return round((time.perf_counter() - t0) * 1000.0, 3)


@dataclass(frozen=True)
class Loaded:
    """One corpus revision and the index built from it. Swapped as a whole, so a request that took
    it never mixes two revisions."""

    docs: list[Document]
    index: InMemoryIndex
    corpus_version: str
    revision: str


class Assistant:
    def __init__(self, settings: Settings, *, store: Store | None = None, embedder: Embedder | None = None,
                 generator=None, cache=None, publisher=None, metrics: Metrics | None = None) -> None:
        self.settings = settings
        self.store = store if store is not None else MemoryStore()
        self.embedder = embedder if embedder is not None else build_embedder(settings)
        self.generator = generator if generator is not None else build_generator(settings)
        self.cache = cache
        # with Kafka the outbox relay publishes; without it the stats are applied in process
        self.events_enabled = settings.kafka.enabled
        self.publisher = publisher
        self.metrics = metrics or Metrics()
        self._loaded: Loaded | None = None
        # Several API replicas share one Postgres corpus; each keeps the document list (for the
        # version in force on as_of) in memory and reloads it when another replica changed it.
        # One lock orders ingestion and reloads, so an older index never replaces a newer one.
        self._corpus_lock = threading.RLock()
        self._synced_at = 0.0
        self.sync_interval_s = 2.0
        s = settings
        # everything that shapes an answer besides the question, the date, the mode and the corpus
        self._answer_settings = hashlib.sha256(repr((
            self.generator.name, s.min_support, s.citation_support, s.citation_check, s.answer_top_n,
            s.chunk_max_words, s.chunk_overlap_sentences, self.embedder.name, s.search_backend, s.bm25_k1,
            s.bm25_b, s.rrf_k, s.candidates)).encode()).hexdigest()[:12]

    @property
    def docs(self) -> list[Document]:
        return self._loaded.docs if self._loaded else []

    @property
    def index(self) -> InMemoryIndex | None:
        return self._loaded.index if self._loaded else None

    @property
    def corpus_version(self) -> str:
        return self._loaded.corpus_version if self._loaded else ""

    # ---- construction -----------------------------------------------------------------

    @classmethod
    def from_settings(cls, settings: Settings) -> Assistant:
        from .cache import open_cache

        store = open_store(settings, keep_outbox=settings.kafka.enabled)
        a = cls(settings, store=store, cache=open_cache(settings))
        a.bootstrap()
        return a

    def bootstrap(self, auto_ingest: bool = True) -> None:
        """Load the corpus from the store; an empty store is seeded from CORPUS_DIR."""
        with self._corpus_lock:
            for _ in range(10):
                # the revision is read first: a write in between only means one reload too many
                revision = self.store.corpus_revision()
                docs, vectors, embedder_name = self.store.load_documents()
                if not docs:
                    break
                if embedder_name == self.embedder.name:
                    self._rebuild(docs, vectors, revision)
                    log.info("index loaded from store", extra={"fields": {
                        "documents": len(docs), "chunks": len(self.index.chunks), "store": self.store.kind}})
                    return
                log.warning("stored vectors were made by another embedder or chunk setting, re-embedding",
                            extra={"fields": {"stored": embedder_name, "current": self.embedder.name}})
                # refused when an upload arrived meanwhile: then load again, with that version
                self.store.replace_corpus(docs, self._embed_docs(docs), self.embedder.name,
                                          self._corpus_events(docs, "indexed"), revision)
            else:
                raise RuntimeError("the stored corpus kept changing while it was re-embedded; start again")
        if auto_ingest:
            self.ingest_folder()

    def _embed_docs(self, docs: list[Document]) -> dict[str, np.ndarray]:
        chunks = [c for d in docs for c in d.chunks]
        out: dict[str, np.ndarray] = {}
        for i in range(0, len(chunks), EMBED_BATCH):
            batch = chunks[i:i + EMBED_BATCH]
            mat = self.embedder.embed([c.index_text for c in batch])
            out.update({c.chunk_id: mat[j] for j, c in enumerate(batch)})
        return out

    def _rebuild(self, docs: list[Document], vectors: dict[str, np.ndarray], revision: str) -> None:
        s = self.settings
        index_cls = InMemoryIndex
        kwargs: dict[str, Any] = {}
        if s.search_backend == "postgres" and self.store.kind == "postgres":
            from .pgstore import PgIndex

            index_cls, kwargs = PgIndex, {"store": self.store}
        index = index_cls(docs, self.embedder, k1=s.bm25_k1, b=s.bm25_b, rrf_k=s.rrf_k,
                          candidates=s.candidates, vectors=vectors, **kwargs)
        self._loaded = Loaded(list(docs), index, corpus_version(docs), revision)

    def _corpus_events(self, docs: list[Document], action: str) -> dict[str, Event]:
        if not self.events_enabled:
            return {}
        from .events import corpus_event

        s = self.settings
        return {d.key: corpus_event(s.kafka.corpus_topic, d, action, s.schema_dir) for d in docs}

    def _store_docs(self, docs: list[Document], action: str) -> list[str]:
        """Adds or replaces these versions; every other stored version stays. Returns the keys that
        changed. The embeddings are made before the lock, so a slow provider blocks nobody."""
        try:
            vectors = self._embed_docs(docs)
        except EmbeddingError as exc:
            raise UnavailableError(f"nothing was stored: {exc}") from exc
        with self._corpus_lock:
            try:
                changed = self.store.upsert_documents(docs, vectors, self.embedder.name,
                                                      self._corpus_events(docs, action))
            except EmbedderMismatchError as exc:
                raise ConflictError(str(exc)) from exc
            self._reload()
        return changed

    def _reload(self) -> bool:
        """Under the corpus lock: build the index of the stored corpus unless it is loaded already."""
        revision = self.store.corpus_revision()
        if self._loaded is not None and revision == self._loaded.revision:
            return False
        docs, vectors, embedder_name = self.store.load_documents()
        if not docs or embedder_name != self.embedder.name:
            return False
        self._rebuild(docs, vectors, revision)
        return True

    # ---- ingestion ----------------------------------------------------------------------

    def _read_folder(self, folder: Path) -> list[Document]:
        try:
            docs = load_corpus(folder, max_words=self.settings.chunk_max_words,
                               overlap_sentences=self.settings.chunk_overlap_sentences)
        except CorpusError as exc:
            raise AssistantError(f"cannot load the corpus: {exc}") from exc
        if not docs:
            raise AssistantError(f"no Markdown documents in {folder}")
        return docs

    def load_exactly_the_folder(self) -> None:
        """For an evaluation in a schema of its own: makes the store hold CORPUS_DIR and nothing
        else, whatever corpus, chunking or embedder an earlier run left there."""
        docs = self._read_folder(Path(self.settings.corpus_dir))
        vectors = self._embed_docs(docs)
        with self._corpus_lock:
            while not self.store.replace_corpus(docs, vectors, self.embedder.name, {}, self.store.corpus_revision()):
                pass  # another evaluation was faster
            self._reload()

    def ingest_folder(self, folder: str | Path | None = None) -> dict:
        """Adds or replaces every document version of the folder. Versions that are not in the
        folder, such as uploads, stay in the store."""
        folder = Path(folder or self.settings.corpus_dir)
        t0 = time.perf_counter()
        docs = self._read_folder(folder)
        changed = self._store_docs(docs, "indexed")
        out = {"documents": len(docs), "chunks": sum(len(d.chunks) for d in docs), "changed": len(changed),
               "corpus_version": self.corpus_version, "embedder": self.embedder.name, "took_ms": _ms(t0)}
        log.info("corpus indexed", extra={"fields": {**out, "folder": folder.name}})
        self.metrics.inc("regrag_ingest_total", "Corpus re-index and upload operations", kind="folder")
        return out

    def ingest_text(self, text: str, filename: str = "<upload>") -> dict:
        _check_text("document", text)
        try:
            doc = parse_document(text, filename, max_words=self.settings.chunk_max_words,
                                 overlap_sentences=self.settings.chunk_overlap_sentences, new=True)
        except CorpusError as exc:
            raise AssistantError(f"cannot parse the document: {exc}") from exc
        if doc.effective_date.year < MIN_YEAR:
            raise AssistantError(f"cannot parse the document: effective_date must be in the years {MIN_YEAR} to 9999")
        if len(doc.version) > MAX_VERSION or any(len(s.number) > MAX_VERSION for s in doc.sections):
            raise AssistantError("cannot parse the document: a version or section number has more than "
                                 f"{MAX_VERSION} characters")
        created = bool(self._store_docs([doc], "uploaded"))
        out = {"created": created, "doc_id": doc.doc_id, "version": doc.version, "chunks": len(doc.chunks),
               "corpus_version": self.corpus_version}
        log.info("document uploaded", extra={"fields": out})
        self.metrics.inc("regrag_ingest_total", "Corpus re-index and upload operations", kind="upload")
        return out

    def sync(self, force: bool = False) -> bool:
        """Reload the corpus if another process changed it since this one last loaded it.

        Checked at most every ``sync_interval_s`` seconds, by one request at a time: the others go
        on with the loaded index. A store error keeps the current index (stale but serving) and
        is logged; the next check tries again.
        """
        if not force and time.monotonic() - self._synced_at < self.sync_interval_s:
            return False
        if not self._corpus_lock.acquire(blocking=force):
            return False
        try:
            self._synced_at = time.monotonic()
            if not self._reload():
                return False
        except Exception as exc:  # noqa: BLE001 - any store failure: keep serving the loaded index
            log.warning("corpus sync failed", extra={"fields": {"error": type(exc).__name__}})
            return False
        finally:
            self._corpus_lock.release()
        log.info("corpus reloaded", extra={"fields": {"documents": len(self.docs),
                                                      "corpus_version": self.corpus_version}})
        return True

    # ---- reads --------------------------------------------------------------------------

    def documents(self, as_of: str | date | None = None) -> list[dict]:
        self.sync()
        day = parse_as_of(as_of)
        docs = self.docs
        current = in_force(docs, day)
        out = []
        for d in sorted(docs, key=lambda d: (d.doc_id, d.effective_date)):
            out.append({
                "doc_id": d.doc_id, "title": d.title, "version": d.version,
                "effective_date": d.effective_date.isoformat(), "owner": d.owner, "supersedes": d.supersedes,
                "source": d.source, "sections": len(d.sections), "chunks": len(d.chunks),
                "in_force": d.key in current, "sha256": d.sha256,
            })
        return out

    def section_text(self, doc_id: str, version: str, section: str) -> dict | None:
        self.sync()
        for d in self.docs:
            if d.doc_id == doc_id and d.version == version:
                for s in d.sections:
                    if s.number == section:
                        return {"doc_id": doc_id, "version": version, "title": d.title, "section": section,
                                "heading": s.heading, "text": s.body}
        return None

    def _query_vector(self, query: str) -> np.ndarray:
        if self.cache is not None:
            hit = self.cache.get_embedding(self.embedder.name, query, self.embedder.dim)
            if hit is not None:
                return hit
        vec = embed_query(self.embedder, query)
        if self.cache is not None:
            self.cache.put_embedding(self.embedder.name, query, vec)
        return vec

    def _retrieve(self, query: str, mode: str, k: int, day: date) -> tuple[Loaded, list[Hit], str | None]:
        """The ranked chunks, the corpus they came from and a note when the ranking is not what the
        mode promises. Without the embedding service hybrid mode ranks by keywords alone; dense mode
        cannot work."""
        note = None
        qvec = None
        if mode != "bm25":
            try:
                qvec = self._query_vector(query)
            except EmbeddingError as exc:
                log.warning("query embedding failed", extra={"fields": {"error": str(exc), "mode": mode}})
                if mode == "dense":
                    raise UnavailableError("the embedding service could not be reached; "
                                           "try again later or use mode bm25") from exc
                mode, note = "bm25", RANKING_NOTE
        loaded = self._loaded
        if loaded is None:
            raise UnavailableError("no documents are loaded yet")
        try:
            return loaded, loaded.index.search(query, mode, k, day, qvec), note
        except StaleIndexError:
            # another replica changed the corpus a moment ago: load it now and rank once more
            self.sync(force=True)
            loaded = self._loaded
            try:
                return loaded, loaded.index.search(query, mode, k, day, qvec), note
            except StaleIndexError:
                # the reload did not help: rank only what is loaded, for this request alone
                index = copy.copy(loaded.index)
                index.drop_unknown = True
                return loaded, index.search(query, mode, k, day, qvec), note

    def search(self, query: str, k: int = 10, mode: str = "hybrid", as_of: str | date | None = None) -> dict:
        if mode not in MODES:
            raise AssistantError(f"mode must be one of {', '.join(MODES)}")
        if not 1 <= k <= 50:
            raise AssistantError("k must be between 1 and 50")
        _check_text("query", query)
        pii = detect_pii(query)
        if pii.found:
            # search never runs on personal data either
            raise AssistantError("the query contains personal data; remove it and search again")
        day = parse_as_of(as_of)
        self.sync()
        t0 = time.perf_counter()
        loaded, hits, note = self._retrieve(query, mode, k, day)
        took = _ms(t0)
        self.metrics.inc("regrag_search_total", "Search requests", mode=mode)
        return {"query": query, "mode": mode, "k": k, "as_of": day.isoformat(), "backend": loaded.index.backend,
                "ranking_note": note, "results": [h.as_dict() for h in hits], "latency_ms": took}

    def audit(self, request_id: str) -> dict | None:
        return self.store.get_audit(request_id)

    # ---- ask ----------------------------------------------------------------------------

    def ask(self, question: str, as_of: str | date | None = None, mode: str | None = None,
            *, use_cache: bool = True) -> dict:
        mode = mode or self.settings.ask_mode
        if mode not in MODES:
            raise AssistantError(f"mode must be one of {', '.join(MODES)}")
        _check_text("question", question)
        day = parse_as_of(as_of)
        self.sync()
        rid = new_request_id()
        token = request_id_var.set(rid)
        t0 = time.perf_counter()
        try:
            result = self._ask(question, day, mode, rid, t0, use_cache)
        finally:
            request_id_var.reset(token)
        return result

    def _refusal(self, reason: str, detail: str, text: str | None = None) -> dict:
        return {"answer": text or REFUSAL_TEXT[reason], "refused": True, "refusal_reason": reason,
                "refusal_detail": detail, "citations": [], "sentences": [], "removed_sentences": 0}

    def _ask(self, question: str, day: date, mode: str, rid: str, t0: float, use_cache: bool) -> dict:
        pii = detect_pii(question)
        stored_question = pii.redacted if pii.found else question
        hits: list[Hit] = []
        support = None
        cache_state = None
        note = None
        failure: Exception | None = None
        loaded = self._loaded
        version = loaded.corpus_version if loaded else ""
        if pii.found:
            core = self._refusal("PII_DETECTED", f"personal data found: {', '.join(pii.kinds)}")
        elif asks_for_advice(question):
            core = self._refusal("REQUIRES_PROFESSIONAL_ADVICE", "the question asks for advice or a case decision")
        elif not in_scope(question):
            core = self._refusal("OUT_OF_SCOPE", "no term of the regulated payments domain in the question")
        else:
            key = None
            if self.cache is not None and use_cache:
                key = self.cache.answer_key(question, day.isoformat(), mode, version, self._answer_settings)
                cached = self.cache.get_answer(key)
                cache_state = "miss"
                if cached is not None:
                    cache_state = "hit"
                    return self._finish(rid, stored_question, day, mode, t0, cached["core"], cached["retrieval"],
                                        cached["support"], cache_state, None, version)
            usable = False
            try:
                loaded, hits, note = self._retrieve(question, mode, ASK_K, day)
                core, support, usable = self._answer(question, day, hits, loaded.index)
            except UnavailableError as exc:
                failure = exc
                core = self._refusal("UNSUPPORTED_ANSWER", str(exc), FAILURE_TEXT)
            except Exception as exc:  # noqa: BLE001 - recorded in the audit trail, then raised
                failure = exc
                core = self._refusal("UNSUPPORTED_ANSWER", f"internal error: {type(exc).__name__}", FAILURE_TEXT)
            # a failed model call or a ranking without vectors may be right again in a second; an
            # answer from a corpus that was reloaded meanwhile belongs to another key
            if key is not None and usable and note is None and loaded.corpus_version == version:
                self.cache.put_answer(key, {"core": core, "retrieval": [h.as_dict() for h in hits],
                                            "support": support})
        result = self._finish(rid, stored_question, day, mode, t0, core, [h.as_dict() for h in hits], support,
                              cache_state, note, loaded.corpus_version if loaded else "")
        if failure is not None:
            raise failure
        return result

    def _answer(self, question: str, day: date, hits: list[Hit], index: InMemoryIndex) -> tuple[dict, float, bool]:
        """The answer or refusal, the evidence support, and whether it may be cached."""
        s = self.settings
        top = hits[: s.answer_top_n]
        for h in top:
            h.support = index.support(question, h.chunk.chunk_id, day)
        support = max((h.support for h in top), default=0.0)
        if support < s.min_support:
            return self._refusal("NO_EVIDENCE", f"best support {support:.3f} is below MIN_SUPPORT "
                                                f"{s.min_support}"), support, True
        generated = self.generator.generate(question, top, index.view(day).bm25.idf)
        if generated.refusal:
            text = MODEL_FAILURE_TEXT if generated.failed else None
            return (self._refusal(generated.refusal, generated.detail or "the generator declined", text), support,
                    not generated.failed)
        checks = check_sentences(generated.sentences, hits, s.citation_support)
        kept = []
        for sent, chk in zip(generated.sentences, checks, strict=True):
            if not s.citation_check:
                kept.append((sent, chk))
            elif chk.supported:
                # an invented or unsupporting marker beside a good one is dropped as well
                kept.append((AnswerSentence(sent.text, chk.supporting_markers), chk))
        # the text of a removed sentence goes nowhere: only the number leaves this method
        removed = len(checks) - len(kept)
        if not kept:
            issues = ", ".join(sorted({c.issue or "?" for c in checks}))
            core = self._refusal("UNSUPPORTED_ANSWER", f"the citation check removed every sentence ({issues})")
            core["removed_sentences"] = removed
            return core, support, True
        sentences = [chk.as_dict() | {"markers": [format_marker(*m) for m in sent.markers], "kept": True}
                     for sent, chk in kept]
        core = {"answer": " ".join(sent.render() for sent, _ in kept), "refused": False, "refusal_reason": None,
                "refusal_detail": None, "citations": self._citations(kept, hits), "sentences": sentences,
                "removed_sentences": removed}
        return core, support, True

    def _citations(self, kept: list[tuple[AnswerSentence, Any]], hits: list[Hit]) -> list[dict]:
        by_marker: dict[tuple[str, str], list[Hit]] = {}
        for h in hits:
            by_marker.setdefault((h.chunk.doc_id, h.chunk.section), []).append(h)
        out: dict[str, dict] = {}
        for sent, chk in kept:
            for m in sent.markers:
                for h in by_marker.get(m, []):
                    c = h.chunk
                    if self.settings.citation_check and c.chunk_id not in chk.supporting_chunks:
                        continue  # another chunk of the same section
                    if c.chunk_id not in out:
                        out[c.chunk_id] = {"doc_id": c.doc_id, "version": c.version, "section": c.section,
                                           "chunk_id": c.chunk_id, "title": c.title, "heading": c.heading,
                                           "marker": format_marker(c.doc_id, c.section),
                                           "quote": best_quote(sent.text, c.text)}
        return list(out.values())

    def _finish(self, rid: str, stored_question: str, day: date, mode: str, t0: float, core: dict,
                retrieval: list[dict], support: float | None, cache_state: str | None, note: str | None,
                version: str) -> dict:
        latency = _ms(t0)
        result = {
            "request_id": rid, **core, "retrieval": retrieval, "latency_ms": latency, "mode": mode,
            "as_of": day.isoformat(), "support": None if support is None else round(support, 4),
            "generator": self.generator.name, "corpus_version": version, "cache": cache_state,
            "citation_check": self.settings.citation_check, "ranking_note": note,
        }
        audit = {
            "request_id": rid, "created_at": datetime.now(UTC).isoformat(),
            "question": stored_question,
            # over the redacted text: the hash of a question with a phone or card number, next to its
            # redacted copy, would let anyone find the number by trying them all
            "question_sha256": hashlib.sha256(stored_question.encode("utf-8")).hexdigest(),
            "as_of": result["as_of"], "mode": mode, "answer": core["answer"], "refused": core["refused"],
            "refusal_reason": core["refusal_reason"], "refusal_detail": core["refusal_detail"],
            "citations": core["citations"], "sentences": core["sentences"],
            "removed_sentences": core["removed_sentences"], "citation_check": result["citation_check"],
            "ranking_note": note,
            "retrieved": [{"chunk_id": r["chunk_id"], "rank": r["rank"], "score": r["score"]} for r in retrieval],
            "support": result["support"], "latency_ms": latency, "generator": self.generator.name,
            "corpus_version": version, "cache": cache_state,
        }
        from .events import answer_event

        event = answer_event(self.settings.kafka.answers_topic, audit, self.settings.schema_dir)
        self.store.record_answer(audit, event if self.events_enabled else None)
        if not self.events_enabled:
            # no broker: the same handler the Kafka consumer runs, applied in process
            self.store.apply_answer_event(event[2]["event_id"], event[2])
        outcome = "refused" if core["refused"] else "answered"
        self.metrics.inc("regrag_ask_total", "Questions by outcome and refusal reason", outcome=outcome,
                         reason=core["refusal_reason"] or "none", mode=mode)
        self.metrics.observe("regrag_ask_latency_ms", latency, "Ask latency in milliseconds", mode=mode)
        fields = {"outcome": outcome, "reason": core["refusal_reason"], "mode": mode, "as_of": result["as_of"],
                  "latency_ms": latency, "citations": [c["chunk_id"] for c in core["citations"]],
                  "top_chunk": retrieval[0]["chunk_id"] if retrieval else None, "cache": cache_state,
                  "question_sha256": audit["question_sha256"][:16]}
        if core["refused"]:
            log.info("question refused", extra={"fields": {**fields, "detail": core["refusal_detail"]}})
        else:
            log.info("question answered", extra={"fields": fields})
        return result

    # ---- health -------------------------------------------------------------------------

    def health(self) -> dict:
        return {
            "status": "ok", "documents": len(self.docs),
            "chunks": len(self.index.chunks) if self.index else 0, "corpus_version": self.corpus_version,
            "store": self.store.kind, "search_backend": self.index.backend if self.index else None,
            "ask_mode": self.settings.ask_mode, "embedder": self.embedder.name, "generator": self.generator.name,
            "citation_check": self.settings.citation_check,
            "cache": self.cache.describe() if self.cache else None,
            "kafka": {"enabled": self.events_enabled, "answers_topic": self.settings.kafka.answers_topic},
        }

    def ready(self) -> tuple[bool, dict]:
        """Ready when the documents are loaded and the store answers. Redis is reported but never
        decides: without it the API still answers, only uncached and without a shared limit."""
        checks = {"index": self.index is not None and bool(self.docs), "store": self.store.ping()}
        ok = all(checks.values())
        if self.cache is not None:
            checks["redis"] = self.cache.ping()
        return ok, checks
