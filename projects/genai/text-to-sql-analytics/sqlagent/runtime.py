# Author: Animesh Kumar Dubey

"""Wire the components from Settings: warehouse executor, schema index, cache, app store,
model, generator, events and the agent. Used by the API, the CLI and the workers."""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from .agent import Agent
from .cache import Cache, RateLimiter, open_cache
from .config import Settings
from .embeddings import Embedder
from .events.publisher import DirectEvents, EventSink, KafkaEvents
from .events.worker import apply_feedback_event, apply_query_event
from .executor import DuckDBExecutor, Executor, PostgresExecutor
from .generation.llm_generator import LLMGenerator
from .generation.models import Generator
from .generation.standin import StandInGenerator
from .guard import SqlGuard
from .llm.base import UsageMeter
from .llm.factory import MeteredChatModel, build_chat_model, build_embedder
from .metrics import Registry, default_registry
from .retrieval import MemorySchemaIndex, build_documents
from .retrieval.documents import example_doc
from .semantic import Example, SemanticLayer, load_examples, load_semantic_layer
from .store.base import AppStore, Candidate, SchemaIndex
from .store.memory import MemoryAppStore

logger = logging.getLogger(__name__)


def open_executor(settings: Settings) -> Executor:
    if settings.warehouse_backend == "postgres":
        executor = PostgresExecutor(
            settings.database_url,
            schema=settings.warehouse_schema,
            app_schema=settings.db_schema,
            reader_role=settings.reader_role,
            reader_conninfo=settings.warehouse_database_url,
            timeout_ms=settings.statement_timeout_ms,
            pool_size=settings.db_pool_size,
        )
        try:
            executor.check_login()  # fail at start, with the reason, not at the first question
        except BaseException:
            executor.close()
            raise
        return executor
    return DuckDBExecutor(
        settings.warehouse_path, schema=settings.warehouse_schema, timeout_ms=settings.statement_timeout_ms
    )


def open_index(settings: Settings) -> SchemaIndex:
    if settings.database_url:
        from .store.postgres import PostgresSchemaIndex

        return PostgresSchemaIndex(settings.database_url, settings.db_schema, 2)
    return MemorySchemaIndex()


def open_store(settings: Settings) -> AppStore:
    if settings.database_url:
        from .store.postgres import PostgresAppStore

        return PostgresAppStore(settings.database_url, settings.db_schema, settings.db_pool_size)
    return MemoryAppStore()


@dataclass
class Runtime:
    settings: Settings
    layer: SemanticLayer
    examples: list[Example]
    executor: Executor
    values: dict[tuple[str, str], list[str]]
    embedder: Embedder
    index: SchemaIndex
    cache: Cache
    store: AppStore
    meter: UsageMeter
    chat_model: MeteredChatModel | None
    generator: Generator
    guard: SqlGuard
    events: EventSink
    registry: Registry
    agent: Agent
    rate_limiter: RateLimiter
    closers: list[Any] = field(default_factory=list)

    @classmethod
    def build(
        cls,
        settings: Settings | None = None,
        *,
        events: EventSink | None = None,
        cache: Cache | None = None,
        store: AppStore | None = None,
        index: SchemaIndex | None = None,
        executor: Executor | None = None,
        generator: Generator | None = None,
        auto_index: bool = True,
    ) -> Runtime:
        settings = settings or Settings.from_env()
        layer = load_semantic_layer()
        examples = load_examples()
        executor = executor or open_executor(settings)
        values = executor.distinct_values()
        embedder = build_embedder(settings)
        index = index or open_index(settings)
        cache = cache or open_cache(settings.redis_url, settings.redis_prefix, settings.redis_ca_cert)
        store = store or open_store(settings)
        meter = UsageMeter(settings.price_input_per_mtok, settings.price_output_per_mtok)
        chat_model = build_chat_model(settings, meter, cache)
        if generator is None:
            generator = LLMGenerator(chat_model) if chat_model is not None else StandInGenerator(layer, values)
        guard = SqlGuard(
            layer,
            physical_schema=settings.warehouse_schema,
            max_rows=settings.max_rows,
            max_chars=settings.max_sql_chars,
        )
        if events is None:
            if settings.kafka_bootstrap_servers:
                events = KafkaEvents.from_settings(settings)
            else:
                events = DirectEvents(
                    lambda e: apply_query_event(store, e), lambda e: apply_feedback_event(store, guard, e)
                )
        registry = default_registry()
        agent = Agent(
            settings,
            layer,
            index,
            embedder,
            generator,
            executor,
            cache,
            events=events,
            summary_model=chat_model,
            registry=registry,
            values=values,
        )
        runtime = cls(
            settings,
            layer,
            examples,
            executor,
            values,
            embedder,
            index,
            cache,
            store,
            meter,
            chat_model,
            generator,
            guard,
            events,
            registry,
            agent,
            RateLimiter(cache, settings.rate_limit_per_minute),
        )
        runtime._register_gauges()
        if auto_index and not runtime.index.counts():
            runtime.index_schema()
        return runtime

    def _register_gauges(self) -> None:
        self.registry.gauge(
            "sql_schema_docs",
            "Documents in the schema index by kind",
            lambda: {k: float(v) for k, v in self.index.counts().items()},
        )
        self.registry.gauge(
            "sql_llm_cost_usd",
            "Estimated model spend since start",
            lambda: {"": float(self.meter.snapshot()["cost_usd"])},
        )

    # -- indexing and review -----------------------------------------------------------

    def index_schema(self) -> dict[str, int]:
        docs = build_documents(self.layer, self.examples, self.values)
        vectors = self.embedder.embed([d.text for d in docs])
        self.index.replace(docs, vectors, getattr(self.embedder, "name", "embedder"))
        return self.index.counts()

    def review(self, candidate_id: int, approve: bool, reviewer: str) -> Candidate:
        """Approve (index as a verified example) or reject a candidate from feedback."""
        candidate = self.store.review(candidate_id, approve, reviewer)
        if approve:
            example = Example(f"fb{candidate.candidate_id}", candidate.question, candidate.sql, source="feedback")
            doc = example_doc(example)
            self.index.add([doc], self.embedder.embed([doc.text]))
        return candidate

    def feedback_event(
        self,
        query_id: str,
        user_id: str,
        rating: str,
        *,
        corrected_sql: str | None = None,
        comment: str | None = None,
        question: str,
        sql: str | None,
        tenant: str | None,
    ) -> dict[str, Any]:
        return {
            "event_id": uuid.uuid4().hex,
            "event_type": "sql.feedback.submitted",
            "occurred_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "query_id": query_id,
            "user_id": user_id,
            "tenant": tenant,
            "rating": rating,
            "question": question[:2000],
            "sql": sql,
            "corrected_sql": corrected_sql or None,
            "comment": comment or None,
        }

    def close(self) -> None:
        for obj in (self.events, self.executor, self.index, self.store):
            close = getattr(obj, "close", None)
            if close is not None:
                try:
                    close()
                except Exception:  # shutdown is best effort
                    pass
