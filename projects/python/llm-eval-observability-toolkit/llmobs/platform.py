# Wiring: builds the collector, online evaluators, alert engine and outbox relay from Settings.
# Each external service is optional: DATABASE_URL switches the store to Postgres, REDIS_URL the
# rate limiter and judge cache to Redis, KAFKA_BOOTSTRAP_SERVERS the event transport
# to Kafka. Without Kafka the outbox is drained synchronously into the in-process bus, so a span
# is evaluated before POST /v1/traces returns (handy for tests and the demo).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from llmobs.alerts import AlertEngine
from llmobs.bus import InProcessBus, KafkaPublisher, OutboxRelay
from llmobs.collector import IngestService, OnlineEvaluator, SpanValidator
from llmobs.config import ConfigError, SharedConfig
from llmobs.evaluators import EvaluatorSet
from llmobs.judge import Judge, MemoryVerdictCache, ModelJudge, RedisVerdictCache, StandinJudge
from llmobs.metrics import Metrics
from llmobs.redis_support import MemoryRateLimiter, RedisGate, RedisRateLimiter, redis_client
from llmobs.sdk.providers import AnthropicProvider, OpenAIProvider
from llmobs.sdk.redaction import Redactor
from llmobs.settings import Settings
from llmobs.store import Store, open_store

log = logging.getLogger("llmobs.platform")


def build_judge(settings: Settings, shared: SharedConfig, redis: Any | None) -> Judge:
    ev = shared.evaluators
    settings.check_judge()
    if settings.judge_provider == "anthropic":
        scorer: Any = ModelJudge(AnthropicProvider(settings.anthropic_api_key), settings.anthropic_model)
    elif settings.judge_provider == "openai":
        scorer = ModelJudge(OpenAIProvider(settings.openai_api_key), settings.openai_model)
    else:
        scorer = StandinJudge(ev.stopwords, ev.refusal_phrases)
    cache = RedisVerdictCache(redis, settings.redis_prefix) if redis is not None else MemoryVerdictCache()
    return Judge(scorer, cache)


@dataclass
class Platform:
    settings: Settings
    shared: SharedConfig
    store: Store
    metrics: Metrics
    redis: Any | None
    redactor: Redactor
    evaluators: EvaluatorSet
    ingest: IngestService
    online: OnlineEvaluator
    alerts: AlertEngine
    relay: OutboxRelay
    bus: InProcessBus | None
    rate_limiter: Any
    # What "now" is when a query needs it; the demo sets it to the end of its simulated day.
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)

    @classmethod
    def build(
        cls, settings: Settings | None = None, store: Store | None = None, shared: SharedConfig | None = None
    ) -> Platform:
        settings = settings or Settings.from_env()
        shared = shared or SharedConfig.load(settings.paths)
        store = store or open_store(settings.database_url, settings.db_schema)
        metrics = Metrics(routes=shared.evaluators.routes, models=shared.prices.models)
        try:
            redis = redis_client(settings.redis_url) if settings.redis_url else None
        except ValueError as exc:
            raise ConfigError(f"REDIS_URL is not usable: {exc}") from exc
        gate = RedisGate(redis) if redis is not None else None  # one pause for every use of Redis
        redactor = Redactor.from_config(settings.paths.evaluators)
        judge = build_judge(settings, shared, gate)
        evaluators = EvaluatorSet(shared.evaluators, judge, redactor)
        evaluators.on_judge_unavailable = metrics.judge_unavailable.inc

        def message_schema(name: str) -> dict[str, Any]:
            return json.loads((settings.paths.schemas_dir / name).read_text(encoding="utf-8"))

        ingest = IngestService(
            store,
            shared.prices,
            SpanValidator(shared.span_schema),
            metrics,
            settings.max_batch_spans,
            message_schema=message_schema("span.ingested.v1.schema.json"),
        )
        online = OnlineEvaluator(evaluators, store, metrics)
        alerts = AlertEngine(shared.alerts, store, metrics, message_schema("alert.v1.schema.json"))
        bus: InProcessBus | None = None
        if settings.kafka_bootstrap:
            publisher: Any = KafkaPublisher(
                settings.kafka_bootstrap, settings.kafka_prefix, settings.kafka_client, settings.kafka_compression
            )
        else:
            bus = InProcessBus()
            bus.subscribe("spans.v1", online.handle)
            publisher = bus
        relay = OutboxRelay(store, publisher, metrics, retention_days=settings.outbox_retention_days)
        if bus is not None:
            ingest.after_ingest.append(relay.drain)
            alerts.after_evaluate.append(relay.drain)
        limiter = (
            RedisRateLimiter(gate, settings.redis_prefix, settings.ingest_rate_per_min)
            if gate is not None
            else MemoryRateLimiter(settings.ingest_rate_per_min)
        )
        log.info("platform ready", extra=settings.describe())
        return cls(settings, shared, store, metrics, redis, redactor, evaluators, ingest, online, alerts, relay, bus, limiter)

    def readiness(self) -> dict[str, Any]:
        """Only `store` decides whether the service is ready: without Redis the limiter lets requests
        through and the judge runs without its cache, and the outbox keeps events until Kafka is back."""
        checks: dict[str, Any] = {"store": self.store.ping()}
        if self.redis is not None:
            try:
                checks["redis"] = bool(self.redis.ping())
            except Exception:
                checks["redis"] = False
        checks["outbox_pending"] = self.outbox_pending() if checks["store"] else None
        return checks

    def outbox_pending(self) -> int | None:
        """The backlog, also as the gauge; None (and the gauge as it was) when the store does not answer."""
        try:
            pending = self.store.outbox_pending()
        except Exception as exc:
            log.warning("outbox backlog not read", extra={"error": str(exc)})
            return None
        self.metrics.outbox_pending.set(pending)
        return pending

    def close(self) -> None:
        self.alerts.stop()
        self.relay.stop()
        self.store.close()
