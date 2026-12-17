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
   not retrieved, or are not supported by the chunk they cite; nothing left ->
   ``UNSUPPORTED_ANSWER``

Every request, answered or refused, gets an audit record and (with Kafka) an ``answers.v1``
event written in the same transaction as the audit row (transactional outbox).
"""

from __future__ import annotations

import hashlib
import logging
import time
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import numpy as np

from .citations import AnswerSentence, best_quote, check_sentences, format_marker
from .config import Settings
from .corpus import CorpusError, Document, corpus_version, in_force, load_corpus, parse_document
from .embeddings import Embedder, build_embedder
from .generate import build_generator
from .guard import asks_for_advice, detect_pii, in_scope
from .logs import request_id_var
from .metrics import Metrics
from .retrieval import MODES, Hit, InMemoryIndex
from .store import MemoryStore, Store, new_request_id, open_store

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

ASK_K = 5  # chunks retrieved per question; the generator reads the top ANSWER_TOP_N of them


class AssistantError(ValueError):
    """A bad request (unknown mode, bad date, unparseable upload)."""


def parse_as_of(value: str | date | None) -> date:
    if value is None or value == "":
        return date.today()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise AssistantError("as_of must be YYYY-MM-DD") from None


def _ms(t0: float) -> float:
    return round((time.perf_counter() - t0) * 1000.0, 3)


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
        self.docs: list[Document] = []
        self.index: InMemoryIndex | None = None
        self.corpus_version = ""
        # Several API replicas share one Postgres corpus; each keeps the document list (for the
        # version in force on as_of) in memory and reloads it when another replica changed it.
        self._revision: str | None = None
        self._synced_at = 0.0
        self.sync_interval_s = 2.0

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
        self._revision = self.store.corpus_revision()
        docs, vectors, embedder_name = self.store.load_documents()
        if docs and embedder_name == self.embedder.name:
            self._rebuild(docs, vectors)
            log.info("index loaded from store", extra={"fields": {"documents": len(docs),
                                                                  "chunks": len(self.index.chunks),
                                                                  "store": self.store.kind}})
            return
        if docs:
            log.warning("stored vectors were made by another embedder, re-embedding",
                        extra={"fields": {"stored": embedder_name, "current": self.embedder.name}})
            self._store_docs(docs, replace=True)
            return
        if auto_ingest:
            self.ingest_folder()

    def _embed_docs(self, docs: list[Document]) -> dict[str, np.ndarray]:
        chunks = [c for d in docs for c in d.chunks]
        mat = self.embedder.embed([c.index_text for c in chunks])
        return {c.chunk_id: mat[i] for i, c in enumerate(chunks)}

    def _rebuild(self, docs: list[Document], vectors: dict[str, np.ndarray]) -> None:
        s = self.settings
        index_cls = InMemoryIndex
        kwargs: dict[str, Any] = {}
        if s.search_backend == "postgres" and self.store.kind == "postgres":
            from .pgstore import PgIndex

            index_cls, kwargs = PgIndex, {"store": self.store}
        self.index = index_cls(docs, self.embedder, k1=s.bm25_k1, b=s.bm25_b, rrf_k=s.rrf_k,
                               candidates=s.candidates, vectors=vectors, **kwargs)
        self.docs = list(docs)
        self.corpus_version = corpus_version(docs)

    def _corpus_events(self, docs: list[Document], action: str) -> list[tuple[str, str, dict, dict]]:
        if not self.events_enabled:
            return []
        from .events import corpus_event

        return [corpus_event(self.settings.kafka.corpus_topic, d, action) for d in docs]

    def _store_docs(self, docs: list[Document], replace: bool) -> None:
        vectors = self._embed_docs(docs)
        self.store.replace_corpus(docs, vectors, self.embedder.name, self._corpus_events(docs, "indexed"))
        self._revision = self.store.corpus_revision()
        all_docs, all_vectors, _ = self.store.load_documents()
        self._rebuild(all_docs, all_vectors)

    # ---- ingestion ----------------------------------------------------------------------

    def ingest_folder(self, folder: str | Path | None = None) -> dict:
        folder = Path(folder or self.settings.corpus_dir)
        t0 = time.perf_counter()
        try:
            docs = load_corpus(folder, max_words=self.settings.chunk_max_words,
                               overlap_sentences=self.settings.chunk_overlap_sentences)
        except CorpusError as exc:
            raise AssistantError(f"cannot load the corpus: {exc}") from exc
        if not docs:
            raise AssistantError(f"no Markdown documents in {folder}")
        self._store_docs(docs, replace=True)
        out = {"documents": len(docs), "chunks": sum(len(d.chunks) for d in docs),
               "corpus_version": self.corpus_version, "embedder": self.embedder.name, "took_ms": _ms(t0)}
        log.info("corpus indexed", extra={"fields": {**out, "folder": folder.name}})
        self.metrics.inc("regrag_ingest_total", "Corpus re-index and upload operations", kind="folder")
        return out

    def ingest_text(self, text: str, filename: str = "<upload>") -> dict:
        try:
            doc = parse_document(text, filename, max_words=self.settings.chunk_max_words,
                                 overlap_sentences=self.settings.chunk_overlap_sentences)
        except CorpusError as exc:
            raise AssistantError(f"cannot parse {filename}: {exc}") from exc
        vectors = self._embed_docs([doc])
        created = self.store.upsert_document(doc, vectors, self.embedder.name,
                                             self._corpus_events([doc], "uploaded"))
        self._revision = self.store.corpus_revision()
        all_docs, all_vectors, _ = self.store.load_documents()
        self._rebuild(all_docs, all_vectors)
        out = {"created": created, "doc_id": doc.doc_id, "version": doc.version, "chunks": len(doc.chunks),
               "corpus_version": self.corpus_version}
        log.info("document uploaded", extra={"fields": out})
        self.metrics.inc("regrag_ingest_total", "Corpus re-index and upload operations", kind="upload")
        return out

    def sync(self, force: bool = False) -> bool:
        """Reload the corpus if another process changed it since this one last loaded it.

        Checked at most every ``sync_interval_s`` seconds. A store error keeps the current
        index (stale but serving) and is logged; the next check tries again.
        """
        now = time.monotonic()
        if not force and now - self._synced_at < self.sync_interval_s:
            return False
        self._synced_at = now
        try:
            revision = self.store.corpus_revision()
            if revision == self._revision:
                return False
            docs, vectors, embedder_name = self.store.load_documents()
        except Exception as exc:  # noqa: BLE001 - any store failure: keep serving the loaded index
            log.warning("corpus sync failed", extra={"fields": {"error": type(exc).__name__}})
            return False
        if not docs or embedder_name != self.embedder.name:
            return False
        self._rebuild(docs, vectors)
        self._revision = revision
        log.info("corpus reloaded", extra={"fields": {"documents": len(docs), "corpus_version": self.corpus_version}})
        return True

    # ---- reads --------------------------------------------------------------------------

    def documents(self, as_of: str | date | None = None) -> list[dict]:
        self.sync()
        day = parse_as_of(as_of)
        current = in_force(self.docs, day)
        out = []
        for d in sorted(self.docs, key=lambda d: (d.doc_id, d.effective_date)):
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
        vec = self.embedder.embed([query])[0]
        if self.cache is not None:
            self.cache.put_embedding(self.embedder.name, query, vec)
        return vec

    def search(self, query: str, k: int = 10, mode: str = "hybrid", as_of: str | date | None = None) -> dict:
        if mode not in MODES:
            raise AssistantError(f"mode must be one of {', '.join(MODES)}")
        if not 1 <= k <= 50:
            raise AssistantError("k must be between 1 and 50")
        pii = detect_pii(query)
        if pii.found:
            # search never runs on personal data either
            raise AssistantError("the query contains personal data; remove it and search again")
        day = parse_as_of(as_of)
        self.sync()
        t0 = time.perf_counter()
        qvec = None if mode == "bm25" else self._query_vector(query)
        hits = self.index.search(query, mode, k, day, qvec)
        took = _ms(t0)
        self.metrics.inc("regrag_search_total", "Search requests", mode=mode)
        return {"query": query, "mode": mode, "k": k, "as_of": day.isoformat(), "backend": self.index.backend,
                "results": [h.as_dict() for h in hits], "latency_ms": took}

    def audit(self, request_id: str) -> dict | None:
        return self.store.get_audit(request_id)

    # ---- ask ----------------------------------------------------------------------------

    def ask(self, question: str, as_of: str | date | None = None, mode: str | None = None,
            *, use_cache: bool = True) -> dict:
        mode = mode or self.settings.ask_mode
        if mode not in MODES:
            raise AssistantError(f"mode must be one of {', '.join(MODES)}")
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

    def _refusal(self, reason: str, detail: str) -> dict:
        return {"answer": REFUSAL_TEXT[reason], "refused": True, "refusal_reason": reason,
                "refusal_detail": detail, "citations": [], "sentences": []}

    def _ask(self, question: str, day: date, mode: str, rid: str, t0: float, use_cache: bool) -> dict:
        pii = detect_pii(question)
        stored_question = pii.redacted if pii.found else question
        hits: list[Hit] = []
        support = None
        cache_state = None
        if pii.found:
            core = self._refusal("PII_DETECTED", f"personal data found: {', '.join(pii.kinds)}")
        elif asks_for_advice(question):
            core = self._refusal("REQUIRES_PROFESSIONAL_ADVICE", "the question asks for advice or a case decision")
        elif not in_scope(question):
            core = self._refusal("OUT_OF_SCOPE", "no term of the regulated payments domain in the question")
        else:
            key = None
            if self.cache is not None and use_cache:
                key = self.cache.answer_key(question, day.isoformat(), mode, self.corpus_version)
                cached = self.cache.get_answer(key)
                cache_state = "miss"
                if cached is not None:
                    cache_state = "hit"
                    return self._finish(rid, question, stored_question, day, mode, t0, cached["core"],
                                        cached["retrieval"], cached["support"], cache_state)
            qvec = None if mode == "bm25" else self._query_vector(question)
            hits = self.index.search(question, mode, ASK_K, day, qvec)
            core, support = self._answer(question, day, hits)
            if key is not None:
                self.cache.put_answer(key, {"core": core, "retrieval": [h.as_dict() for h in hits],
                                            "support": support})
        return self._finish(rid, question, stored_question, day, mode, t0, core,
                            [h.as_dict() for h in hits], support, cache_state)

    def _answer(self, question: str, day: date, hits: list[Hit]) -> tuple[dict, float]:
        s = self.settings
        top = hits[: s.answer_top_n]
        support = max((self.index.support(question, h.chunk.chunk_id, day) for h in top), default=0.0)
        for h in top:
            h.support = self.index.support(question, h.chunk.chunk_id, day)
        if support < s.min_support:
            return self._refusal("NO_EVIDENCE", f"best support {support:.3f} is below MIN_SUPPORT "
                                                f"{s.min_support}"), support
        idf = self.index.view(day).bm25.idf
        generated = self.generator.generate(question, top, idf)
        if generated.refusal:
            return self._refusal(generated.refusal, generated.detail or "the generator declined"), support
        checks = check_sentences(generated.sentences, hits, s.citation_support)
        kept = [(sent, chk) for sent, chk in zip(generated.sentences, checks, strict=True)
                if chk.supported or not s.citation_check]
        sentences = []
        for chk in checks:
            d = chk.as_dict()
            d["kept"] = chk.supported or not s.citation_check
            sentences.append(d)
        if not kept:
            removed = ", ".join(sorted({c.issue or "?" for c in checks}))
            core = self._refusal("UNSUPPORTED_ANSWER", f"the citation check removed every sentence ({removed})")
            core["sentences"] = sentences
            return core, support
        core = {"answer": " ".join(sent.render() for sent, _ in kept), "refused": False, "refusal_reason": None,
                "refusal_detail": None, "citations": self._citations(kept, hits), "sentences": sentences}
        return core, support

    def _citations(self, kept: list[tuple[AnswerSentence, Any]], hits: list[Hit]) -> list[dict]:
        by_marker: dict[tuple[str, str], list[Hit]] = {}
        for h in hits:
            by_marker.setdefault((h.chunk.doc_id, h.chunk.section), []).append(h)
        out: dict[str, dict] = {}
        for sent, _chk in kept:
            for m in sent.markers:
                for h in by_marker.get(m, []):
                    c = h.chunk
                    if c.chunk_id not in out:
                        out[c.chunk_id] = {"doc_id": c.doc_id, "version": c.version, "section": c.section,
                                           "chunk_id": c.chunk_id, "title": c.title, "heading": c.heading,
                                           "marker": format_marker(c.doc_id, c.section),
                                           "quote": best_quote(sent.text, c.text)}
        return list(out.values())

    def _finish(self, rid: str, question: str, stored_question: str, day: date, mode: str, t0: float,
                core: dict, retrieval: list[dict], support: float | None, cache_state: str | None) -> dict:
        latency = _ms(t0)
        result = {
            "request_id": rid, **core, "retrieval": retrieval, "latency_ms": latency, "mode": mode,
            "as_of": day.isoformat(), "support": None if support is None else round(support, 4),
            "generator": self.generator.name, "corpus_version": self.corpus_version, "cache": cache_state,
        }
        audit = {
            "request_id": rid, "created_at": datetime.now(UTC).isoformat(),
            "question": stored_question,
            "question_sha256": hashlib.sha256(question.encode("utf-8")).hexdigest(),
            "as_of": result["as_of"], "mode": mode, "answer": core["answer"], "refused": core["refused"],
            "refusal_reason": core["refusal_reason"], "refusal_detail": core["refusal_detail"],
            "citations": core["citations"], "sentences": core["sentences"],
            "retrieved": [{"chunk_id": r["chunk_id"], "rank": r["rank"], "score": r["score"]} for r in retrieval],
            "support": result["support"], "latency_ms": latency, "generator": self.generator.name,
            "corpus_version": self.corpus_version, "cache": cache_state,
        }
        from .events import answer_event

        event = answer_event(self.settings.kafka.answers_topic, audit)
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
        checks = {"index": self.index is not None and bool(self.docs), "store": self.store.ping()}
        if self.cache is not None:
            checks["redis"] = self.cache.ping()
        return all(checks.values()), checks
