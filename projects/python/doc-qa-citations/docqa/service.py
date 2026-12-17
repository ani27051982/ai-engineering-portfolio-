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
from .ingest import IngestError, chunk_page, iter_files, parse_document
from .llm import ChatClient, LLMError, build_chat_client
from .retrieval import Hit, Retriever
from .store import IngestResult, Store, open_store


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
            self._corpus_changed()

    def _corpus_changed(self) -> None:
        """Called after a write that changes what retrieval sees: cached answers keyed by
        the previous revision become unreachable."""
        if self.cache is not None:
            self.cache.bump_revision()

    def close(self) -> None:
        self.store.close()

    # ingestion --------------------------------------------------------------------------

    def ingest_bytes(self, data: bytes, filename: str) -> IngestResult:
        doc = parse_document(data, filename)
        existing = self.store.get_document(doc.sha256[:16])
        if existing and existing.sha256 == doc.sha256:
            return IngestResult(existing, created=False)  # no chunking or embedding again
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
            self._corpus_changed()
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
        try:
            raw = self.answerer.answer(question, hits, idf)
        except LLMError as exc:
            return refusal(question, f"generator error: {exc}", support, name, hits)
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
        if not (body["reason"] or "").startswith("generator error"):  # do not cache outages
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
