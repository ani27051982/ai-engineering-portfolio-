# The collector: validates span batches against schemas/span.v1.schema.json (per span, so one bad
# span is rejected with reasons and the rest are stored), applies the checks the schema cannot
# express, prices llm spans from the price table, stores new spans once per span_id and writes
# their span.ingested events to the outbox in the same transaction. Also the online evaluation
# handler that turns a span.ingested event into stored evaluator results.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from jsonschema import Draft202012Validator

from llmobs.config import PriceTable
from llmobs.evaluators import EvaluatorSet, SpanView
from llmobs.logging_setup import correlation_id
from llmobs.metrics import Metrics
from llmobs.store.base import EvalRow, OutboxEvent, SpanRow, Store
from llmobs.util import duration_ms, iso, ns_to_dt

log = logging.getLogger("llmobs.collector")

SPANS_TOPIC = "spans.v1"
ALERTS_TOPIC = "alerts.v1"


class BadBatch(ValueError):
    """400: the body is not a span batch at all."""


class BatchTooLarge(ValueError):
    """413: more spans than the collector accepts in one request."""


@dataclass
class IngestResult:
    accepted: int = 0
    duplicates: int = 0
    rejected: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"accepted": self.accepted, "duplicates": self.duplicates, "rejected": self.rejected}


class SpanValidator:
    def __init__(self, schema: dict[str, Any]) -> None:
        Draft202012Validator.check_schema(schema)
        defs = schema["$defs"]
        self._span = Draft202012Validator({"$schema": schema["$schema"], "$defs": defs, "$ref": "#/$defs/span"})
        self._resource = Draft202012Validator(schema["properties"]["resource"])

    def batch_errors(self, body: Any, max_spans: int) -> list[dict[str, Any]] | None:
        """Raises for a body that is not a batch; returns None when fine."""
        if not isinstance(body, dict) or not isinstance(body.get("spans"), list):
            raise BadBatch("body must be a JSON object with a spans array")
        unknown = sorted(set(body) - {"resource", "spans"})
        if unknown:
            raise BadBatch(f"unknown top-level fields: {', '.join(unknown)}")
        if len(body["spans"]) > max_spans:
            raise BatchTooLarge(f"{len(body['spans'])} spans in one batch, at most {max_spans}")
        if "resource" in body:
            errors = [self._message(e) for e in self._resource.iter_errors(body["resource"])]
            if errors:
                raise BadBatch("bad resource: " + "; ".join(errors))
        return None

    def span_errors(self, span: Any) -> list[str]:
        errors = sorted(self._message(e) for e in self._span.iter_errors(span))
        if errors or not isinstance(span, dict):
            return errors or ["span must be an object"]
        # Checks a JSON Schema cannot express; the same reasons in the Java implementation.
        if span["end_time_unix_nano"] < span["start_time_unix_nano"]:
            errors.append("end_time_unix_nano is before start_time_unix_nano")
        if span.get("parent_span_id") == span["span_id"]:
            errors.append("parent_span_id equals span_id")
        attrs = span["attributes"]
        if span["kind"] == "llm" and span["status"]["code"] == "OK":
            missing = [k for k in ("gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens") if k not in attrs]
            if missing:
                errors.append("an OK llm span needs " + " and ".join(missing))
        return errors

    @staticmethod
    def _message(error: Any) -> str:
        where = "/".join(str(p) for p in error.absolute_path)
        return f"{where or '(span)'}: {error.message}"[:300]


class IngestService:
    def __init__(
        self,
        store: Store,
        prices: PriceTable,
        validator: SpanValidator,
        metrics: Metrics,
        max_batch_spans: int = 1000,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.store = store
        self.prices = prices
        self.validator = validator
        self.metrics = metrics
        self.max_batch_spans = max_batch_spans
        self.clock = clock or (lambda: datetime.now(UTC))
        self.after_ingest: list[Callable[[], None]] = []  # e.g. drain the in-process outbox

    def ingest_batch(self, body: Any) -> IngestResult:
        self.validator.batch_errors(body, self.max_batch_spans)
        resource = body.get("resource") or {}
        result = IngestResult()
        rows: list[SpanRow] = []
        received = self.clock()
        for index, span in enumerate(body["spans"]):
            errors = self.validator.span_errors(span)
            if errors:
                span_id = span.get("span_id") if isinstance(span, dict) else None
                result.rejected.append({"index": index, "span_id": span_id, "errors": errors})
                self.metrics.spans_rejected.inc()
                continue
            rows.append(self._row(span, resource, received))
        new = self.store.insert_spans(rows, self._events_for) if rows else set()
        seen: set[str] = set()
        for row in rows:
            if row.span_id in new and row.span_id not in seen:
                seen.add(row.span_id)
                result.accepted += 1
                self._count(row)
            else:
                result.duplicates += 1
                self.metrics.spans_duplicate.inc()
        log.info(
            "span batch ingested",
            extra={
                "accepted": result.accepted,
                "duplicates": result.duplicates,
                "rejected": len(result.rejected),
                "service": resource.get("service.name"),
            },
        )
        if result.rejected:
            log.warning("spans rejected", extra={"first": result.rejected[0]})
        for hook in self.after_ingest:
            hook()
        return result

    def _row(self, span: dict[str, Any], resource: dict[str, Any], received: datetime) -> SpanRow:
        attrs = dict(span["attributes"])
        for key, value in resource.items():
            attrs.setdefault(key, value)  # the span's own value wins over the batch resource
        kind = span["kind"]
        model = attrs.get("gen_ai.request.model") if kind == "llm" else None
        cost = None
        if kind == "llm":
            priced_model = attrs.get("gen_ai.response.model") or model
            cost = self.prices.cost(
                priced_model, attrs.get("gen_ai.usage.input_tokens"), attrs.get("gen_ai.usage.output_tokens")
            )
            if cost is None:
                self.metrics.unpriced.labels(model=str(priced_model)).inc()
                log.warning("model missing from the price table, cost left null", extra={"model": priced_model})
        start, end = span["start_time_unix_nano"], span["end_time_unix_nano"]
        status = span["status"]
        return SpanRow(
            span_id=span["span_id"],
            trace_id=span["trace_id"],
            parent_span_id=span.get("parent_span_id"),
            name=span["name"],
            kind=kind,
            start_ns=start,
            end_ns=end,
            duration_ms=duration_ms(start, end),
            status=status["code"],
            status_message=status.get("message"),
            app=attrs.get("app.name") or resource.get("service.name"),
            route=attrs.get("app.route"),
            model=model,
            input_tokens=attrs.get("gen_ai.usage.input_tokens"),
            output_tokens=attrs.get("gen_ai.usage.output_tokens"),
            cost_usd=cost,
            attributes=attrs,
            received_at=received,
        )

    def _events_for(self, row: SpanRow) -> list[OutboxEvent]:
        return [
            OutboxEvent(
                SPANS_TOPIC,
                row.trace_id,
                span_ingested_message(row),
                {"schema-version": "1", "correlation-id": correlation_id.get() or row.trace_id},
            )
        ]

    def _count(self, row: SpanRow) -> None:
        self.metrics.spans_ingested.labels(
            app=row.app or "", route=row.route or "", model=row.model or "", status=row.status
        ).inc()
        if row.kind != "llm":
            return
        model = row.model or ""
        self.metrics.llm_latency.labels(route=row.route or "", model=model).observe(row.duration_ms / 1000)
        self.metrics.tokens.labels(model=model, direction="input").inc(row.input_tokens or 0)
        self.metrics.tokens.labels(model=model, direction="output").inc(row.output_tokens or 0)
        if row.cost_usd is not None:
            self.metrics.cost.labels(app=row.app or "", model=model).inc(float(row.cost_usd))


def span_wire(row: SpanRow) -> dict[str, Any]:
    status: dict[str, Any] = {"code": row.status}
    if row.status_message:
        status["message"] = row.status_message
    return {
        "trace_id": row.trace_id,
        "span_id": row.span_id,
        "parent_span_id": row.parent_span_id,
        "name": row.name,
        "kind": row.kind,
        "start_time_unix_nano": row.start_ns,
        "end_time_unix_nano": row.end_ns,
        "status": status,
        "attributes": row.attributes,
    }


def span_ingested_message(row: SpanRow) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "span": span_wire(row),
        "app": row.app,
        "route": row.route,
        "model": row.model,
        "cost_usd": float(row.cost_usd) if row.cost_usd is not None else None,
        "duration_ms": row.duration_ms,
        "received_at": iso(row.received_at),
    }


class OnlineEvaluator:
    """Handles one span.ingested message: sample, evaluate, store the results (idempotent)."""

    def __init__(
        self, evaluators: EvaluatorSet, store: Store, metrics: Metrics, clock: Callable[[], datetime] | None = None
    ) -> None:
        self.evaluators = evaluators
        self.store = store
        self.metrics = metrics
        self.clock = clock or (lambda: datetime.now(UTC))

    def handle(self, message: dict[str, Any]) -> int:
        span = message["span"]
        view = SpanView(
            trace_id=span["trace_id"],
            span_id=span["span_id"],
            kind=span["kind"],
            status=span["status"]["code"],
            route=message.get("route"),
            duration_ms=float(message["duration_ms"]),
            attributes=span["attributes"],
        )
        if not self.evaluators.should_evaluate(view):
            return 0
        now = self.clock()
        rows = [
            EvalRow(
                view.span_id,
                view.trace_id,
                r.evaluator,
                r.passed,
                r.score,
                r.reason,
                message.get("app"),
                message.get("route"),
                message.get("model"),
                span["end_time_unix_nano"],
                now,
            )
            for r in self.evaluators.evaluate(view)
        ]
        stored = self.store.insert_evals(rows)
        for r in rows:
            self.metrics.eval_results.labels(evaluator=r.evaluator, result="pass" if r.passed else "fail").inc()
        failed = [r.evaluator for r in rows if not r.passed]
        log.info(
            "span evaluated",
            extra={"span_id": view.span_id, "route": view.route, "results": len(rows), "failed": failed, "stored": stored},
        )
        return stored


def eval_dict(row: EvalRow) -> dict[str, Any]:
    return {
        "span_id": row.span_id,
        "trace_id": row.trace_id,
        "evaluator": row.evaluator,
        "passed": row.passed,
        "score": row.score,
        "reason": row.reason,
        "app": row.app,
        "route": row.route,
        "model": row.model,
        "span_end_time": iso(ns_to_dt(row.span_end_ns)),
        "evaluated_at": iso(row.evaluated_at),
    }
