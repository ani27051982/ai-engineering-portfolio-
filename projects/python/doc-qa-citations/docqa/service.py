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
from .config import Settings
from .embeddings import Embedder, build_embedder
from .ingest import IngestError, chunk_page, iter_files, parse_document
from .llm import ChatClient, LLMError, build_chat_client
from .retrieval import Hit, Retriever
from .store import IngestResult, Store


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
    ) -> None:
        self.settings = settings or Settings.from_env()
        self.store = store or Store(self.settings.db_path)
        self.embedder = embedder or build_embedder(self.settings)
        if answerer is None:
            chat = chat if chat is not None else build_chat_client(self.settings)
            answerer = LLMAnswerer(chat) if chat is not None else ExtractiveAnswerer()
        self.answerer = answerer
        self.retriever = Retriever(self.store, self.embedder, self.settings)
        self.retriever.ensure_embeddings()

    # ingestion --------------------------------------------------------------------------

    def ingest_bytes(self, data: bytes, filename: str) -> IngestResult:
        doc = parse_document(data, filename)
        existing = [d for d in self.store.list_documents() if d.sha256 == doc.sha256]
        if existing:  # skip chunking and embedding for a file we already have
            return IngestResult(existing[0], created=False)
        chunks = [
            chunk
            for number, text in enumerate(doc.pages, start=1)
            for chunk in chunk_page(text, number, self.settings.chunk_max_words,
                                    self.settings.chunk_overlap_sentences)
        ]
        if not chunks:
            raise IngestError("document produced no chunks")
        vectors = self.embedder.embed([c.text for c in chunks])
        return self.store.add_document(doc, chunks, vectors, self.embedder.name)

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

    def ask(self, question: str, k: int | None = None) -> AnswerResult:
        k = k or self.settings.answer_k
        name = self.answerer.name
        hits = self.retriever.search(question, "hybrid", k)
        if not hits:
            reason = "no documents ingested" if not self.store.counts()["chunks"] else \
                "no passage matched the question"
            return refusal(question, reason, 0.0, name, [])
        support = support_score(question, hits, self.retriever.idf)
        if support < self.settings.min_support:
            return refusal(
                question,
                f"support {support:.3f} is below MIN_SUPPORT {self.settings.min_support:.2f}",
                support, name, hits,
            )
        try:
            raw = self.answerer.answer(question, hits, self.retriever.idf)
        except LLMError as exc:
            return refusal(question, f"generator error: {exc}", support, name, hits)
        return postprocess(question, raw, hits, support=support, generator=name,
                           policy=self.settings.citation_policy)

    def health(self) -> dict:
        return {
            "status": "ok",
            **self.store.counts(),
            "embedder": self.embedder.name,
            "generator": self.answerer.name,
        }
