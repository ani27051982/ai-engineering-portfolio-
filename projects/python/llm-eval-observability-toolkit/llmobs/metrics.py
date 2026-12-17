# Prometheus metrics of the collector, the online evaluators and the alert engine, in a registry
# per service instance (so tests can build several apps in one process). Names follow
# docs/contract.md and are the same in the Java implementation.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

LATENCY_BUCKETS = (0.1, 0.25, 0.5, 1.0, 1.5, 2.0, 2.5, 3.0, 5.0, 10.0, 30.0)


class Metrics:
    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        r = self.registry
        self.spans_ingested = Counter(
            "llmobs_spans_ingested_total", "Spans stored by the collector", ["app", "route", "model", "status"], registry=r
        )
        self.spans_rejected = Counter("llmobs_spans_rejected_total", "Spans rejected by validation", registry=r)
        self.spans_duplicate = Counter("llmobs_spans_duplicate_total", "Spans already stored (same span_id)", registry=r)
        self.llm_latency = Histogram(
            "llmobs_llm_latency_seconds", "Duration of llm spans", ["route", "model"], buckets=LATENCY_BUCKETS, registry=r
        )
        self.tokens = Counter("llmobs_tokens_total", "Tokens of llm spans", ["model", "direction"], registry=r)
        self.cost = Counter("llmobs_cost_usd_total", "Cost of llm spans in USD", ["app", "model"], registry=r)
        self.unpriced = Counter(
            "llmobs_unpriced_spans_total", "llm spans of a model missing from the price table", ["model"], registry=r
        )
        self.eval_results = Counter("llmobs_eval_results_total", "Evaluator results", ["evaluator", "result"], registry=r)
        self.alerts_firing = Gauge("llmobs_alerts_firing", "1 while the rule's alert is firing", ["rule"], registry=r)
        self.rate_limited = Counter("llmobs_ingest_rate_limited_total", "Ingest requests refused by the rate limit", registry=r)
        self.outbox_pending = Gauge("llmobs_outbox_pending", "Outbox events not yet published", registry=r)
