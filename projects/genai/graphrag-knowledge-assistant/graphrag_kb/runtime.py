# Author: Animesh Kumar Dubey

"""Wires the components together from Settings: one place that decides which store,
cache, models and stand-ins a process uses."""

from __future__ import annotations

from dataclasses import dataclass

from .cache import Cache, open_cache
from .config import Settings
from .embeddings import Embedder
from .extraction import Extractor, LLMExtractor, PatternExtractor
from .indexer import Indexer
from .llm import UsageMeter, build_chat_model, build_embedder
from .llm.factory import MeteredChatModel
from .query import QueryEngine
from .reports import ExtractiveReporter, LLMReporter, Reporter
from .store import GraphStore, open_store


@dataclass
class Runtime:
    settings: Settings
    store: GraphStore
    cache: Cache
    meter: UsageMeter
    embedder: Embedder
    model: MeteredChatModel | None
    extractor: Extractor
    reporter: Reporter
    indexer: Indexer
    engine: QueryEngine

    def describe(self) -> dict[str, str]:
        return {
            "store": self.store.backend,
            "cache": self.cache.backend,
            "embedder": self.embedder.name,
            "extractor": self.extractor.name,
            "prompt_version": self.extractor.prompt_version,
            "reporter": self.reporter.name,
            "generator": self.engine.generator,
        }

    def close(self) -> None:
        self.store.close()


def build_runtime(
    settings: Settings | None = None, *, store: GraphStore | None = None, cache: Cache | None = None
) -> Runtime:
    settings = settings or Settings.from_env()
    store = store or open_store(settings)
    cache = cache or open_cache(settings.redis_url, settings.redis_prefix, settings.redis_ca_cert)
    meter = UsageMeter(settings.price_input_per_mtok, settings.price_output_per_mtok)
    embedder = build_embedder(settings)
    model = build_chat_model(settings, meter, cache)
    extractor: Extractor = LLMExtractor(model) if model else PatternExtractor()
    reporter: Reporter = (
        LLMReporter(model, settings.max_report_findings) if model else ExtractiveReporter(settings.max_report_findings)
    )
    indexer = Indexer(store, extractor, embedder, reporter, settings, meter)
    engine = QueryEngine(store, embedder, settings, model, meter)
    return Runtime(settings, store, cache, meter, embedder, model, extractor, reporter, indexer, engine)
