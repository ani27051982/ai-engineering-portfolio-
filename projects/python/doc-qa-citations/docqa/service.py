# Author: Animesh Kumar Dubey

"""The question answering service: ingestion, search and answering in one object."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from .answer import (
    Answerer,
    AnswerResult,
    ExtractiveAnswerer,
    LLMAnswerer,
    postprocess,
    refusal,
    support_score,
)
from .cache import CachedEmbedder, RedisCache, build_cache
from .config import Settings
from .embeddings import Embedder, build_embedder
from .ingest import (
    IngestError,
    ParseLimits,
    check_supported,
    chunk_page,
    content_hash,
    iter_files,
    parse_document,
)
from .llm import ChatClient, build_chat_client
from .retrieval import Hit, Retriever
from .store import IngestResult, Store, open_store
from .text import TEXT_VERSION


@dataclass(frozen=True)
class PathResult:
    path: Path
    result: IngestResult | None = None
    error: str | None = None


class DocQA:
    def __init__(
        self,
        settings: Settings | None = None,
        store: Store | None = None,
        embedder: Embedder | None = None,
        chat: ChatClient | None = None,
        answerer: Answerer | None = None,
        cache: RedisCache | None = None,
    ) -> None:
        self.settings = settings or Settings.from_env()
        self.store = store or open_store(self.settings)
        self.embedder = embedder or build_embedder(self.settings)
        if answerer is None:
            chat = chat if chat is not None else build_chat_client(self.settings)
            answerer = LLMAnswerer(chat) if chat is not None else ExtractiveAnswerer()
        self.answerer = answerer
        self.cache = cache if cache is not None else build_cache(self.settings)
        self.ask_mode = self.settings.resolved_ask_mode()
        query_embedder = CachedEmbedder(self.embedder, self.cache) if self.cache else None
        self.retriever = Retriever(self.store, self.embedder, self.settings, query_embedder)
        if self.retriever.ensure_embeddings():
            self.corpus_changed()

    def corpus_changed(self) -> None:
        """Called after a write that changes what retrieval sees: cached answers keyed by
        the previous revision become unreachable."""
        if self.cache is not None:
            self.cache.bump_revision()

    def close(self) -> None:
        self.store.close()

    # ingestion --------------------------------------------------------------------------

    def find_stored(self, sha256: str, filename: str) -> IngestResult | None:
        """The document with this content, if it is stored and was read with the current text
        rules. An earlier version stored under ``filename`` is then out of date and deleted."""
        existing = self.store.get_document(sha256[:16])
        if (existing is None or existing.sha256 != sha256
                or self.store.text_version(existing.id) < TEXT_VERSION):
            return None
        replaced = self.store.drop_other_version(Path(filename).name, sha256)
        if replaced:
            self.corpus_changed()
        elif self.store.get_document(existing.id) is None:  # replaced by another process
            return None
        return IngestResult(existing, created=False, replaced=replaced)

    def ingest_bytes(self, data: bytes, filename: str) -> IngestResult:
        check_supported(filename)
        sha256 = content_hash(data)
        found = self.find_stored(sha256, filename)
        if found:
            return found  # no parsing, chunking or embedding again
        # Content that older text rules read keeps the name and title it is stored under.
        outdated = self.store.get_document(sha256[:16])
        doc = parse_document(data, outdated.source if outdated else filename, ParseLimits(
            self.settings.max_pdf_pages, self.settings.max_document_chars,
            self.settings.parse_timeout_s))
        chunks = [
            chunk
            for number, text in enumerate(doc.pages, start=1)
            for chunk in chunk_page(text, number, self.settings.chunk_max_words,
                                    self.settings.chunk_overlap_sentences)
        ]
        if not chunks:
            raise IngestError("document produced no chunks")
        vectors = self.embedder.embed([c.text for c in chunks])
        result = self.store.add_document(doc, chunks, vectors, self.embedder.name)
        if result.created:
            self.corpus_changed()
        if not result.created or outdated:  # stored under another name, perhaps
            found = self.find_stored(sha256, filename)
            if found and found.replaced:
                return IngestResult(result.document, result.created, found.replaced)
        return result

    def ingest_paths(self, paths: list[Path], recursive: bool = False) -> list[PathResult]:
        results = []
        for path in iter_files(paths, recursive):
            try:
                results.append(PathResult(path, self.ingest_bytes(path.read_bytes(), path.name)))
            except (IngestError, OSError) as exc:
                results.append(PathResult(path, error=str(exc)))
        return results

    # retrieval and answers --------------------------------------------------------------

    def search(self, query: str, mode: str = "hybrid", k: int = 5) -> list[Hit]:
        return self.retriever.search(query, mode, k)

    def ask(self, question: str, k: int | None = None, mode: str | None = None) -> AnswerResult:
        mode = mode or self.ask_mode
        result = self._ask(question, k or self.settings.answer_k, mode)
        result.mode = mode
        return result

    def _ask(self, question: str, k: int, mode: str) -> AnswerResult:
        name = self.answerer.name
        hits = self.retriever.search(question, mode, k)
        if not hits:
            reason = "no documents ingested" if not self.store.counts()["chunks"] else \
                "no passage matched the question"
            return refusal(question, reason, 0.0, name, [])
        idf = self.retriever.idf_for(question, mode)
        support = support_score(question, hits, idf)
        if support < self.settings.min_support:
            return refusal(
                question,
                f"support {support:.3f} is below MIN_SUPPORT {self.settings.min_support:.2f}",
                support, name, hits,
            )
        # An LLMError goes to the caller: an outage of the model says nothing about whether
        # the documents hold the answer, so it is not a refusal.
        raw = self.answerer.answer(question, hits, idf)
        return postprocess(question, raw, hits, support=support, generator=name,
                           policy=self.settings.citation_policy)

    def ask_cached(self, question: str, k: int | None = None,
                   mode: str | None = None) -> tuple[dict, bool]:
        """The /ask response body, from Redis when the same question was answered with the
        same k, mode and corpus revision; returns (body, cache_hit)."""
        k = k or self.settings.answer_k
        mode = mode or self.ask_mode
        revision = self.cache.corpus_revision() if self.cache is not None else None
        if revision is None:  # no Redis, or Redis unreachable: answer directly
            return self.ask(question, k, mode).to_dict(), False
        context = (f"{self.answerer.name}|{self.embedder.name}|{self.settings.min_support}|"
                   f"{self.settings.citation_policy}")
        key = self.cache.answer_key(question, k, mode, revision, context)
        cached = self.cache.get_answer(key)
        if cached is not None:
            return cached, True
        body = self.ask(question, k, mode).to_dict()
        self.cache.set_answer(key, body)
        return body, False

    def health(self) -> dict:
        return {
            "status": "ok",
            **self.store.counts(),
            "store": self.store.kind,
            "ask_mode": self.ask_mode,
            "embedder": self.embedder.name,
            "generator": self.answerer.name,
        }
