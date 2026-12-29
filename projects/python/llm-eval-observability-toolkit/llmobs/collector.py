# The collector: validates span batches against schemas/span.v1.schema.json (per span, so one bad
# span is rejected with reasons and the rest are stored), applies the checks the schema cannot
# express (values Postgres cannot store, the size of one span), prices llm spans from the price
# table by the response model or else the requested one, stores new spans once per span_id and writes
# their span.ingested events to the outbox in the same transaction. Also the online evaluation
# handler that turns a span.ingested event into stored evaluator results.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from jsonschema import Draft202012Validator, ValidationError

from llmobs.config import PriceTable
from llmobs.evaluators import EvaluatorSet, SpanView
from llmobs.logging_setup import correlation_id
from llmobs.metrics import Metrics
from llmobs.store.base import EvalRow, OutboxEvent, SpanRow, Store
from llmobs.util import MAX_SPAN_BYTES, duration_ms, iso, ns_to_dt, unstorable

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
            reason = unstorable(body["resource"])
            if reason:
                errors = [reason]
            if errors:
                raise BadBatch("bad resource: " + "; ".join(errors))
        return None

    def span_errors(self, span: Any) -> list[str]:
        try:
            return self._span_errors(span)
        except RecursionError:
            return ["span is nested too deeply"]

    def _span_errors(self, span: Any) -> list[str]:
        reason = unstorable(span)
        if reason:
            return [f"(span): {reason}"]
        errors = sorted(self._message(e) for e in self._span.iter_errors(span))
        if errors or not isinstance(span, dict):
            return errors or ["span must be an object"]
        # Checks a JSON Schema cannot express; the same reasons in the Java implementation.
        if span["end_time_unix_nano"] < span["start_time_unix_nano"]:
            errors.append("end_time_unix_nano is before start_time_unix_nano")
        if span.get("parent_span_id") == span["span_id"]:
            errors.append("parent_span_id equals span_id")
        attrs = span["attributes"]
        if any(name.endswith("\n") for name in attrs):  # "$" in a pattern also matches before a last newline
            errors.append("attributes: a name ends with a newline")
        size = len(json.dumps(span, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        if size > MAX_SPAN_BYTES:
            errors.append(f"span is {size} bytes as JSON, at most {MAX_SPAN_BYTES}")
        if span["kind"] == "llm" and span["status"]["code"] == "OK":
            missing = [k for k in ("gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens") if k not in attrs]
            if missing:
                errors.append("an OK llm span needs " + " and ".join(missing))
        return errors

    @staticmethod
    def _message(error: Any) -> str:
        """The reason without the value where that may be a long text (a prompt must not end up in a log)."""
        where = "/".join(str(p) for p in error.absolute_path)
        text = error.message
        if error.validator == "maxLength":
            text = f"longer than {error.validator_value} characters"
        elif error.validator == "maxItems":
            text = f"more than {error.validator_value} items"
        elif error.validator == "oneOf" and where.startswith("attributes"):
            text = "not a string, number, boolean or list of strings within the limits"
        elif error.validator == "type" and where.startswith("attributes"):
            text = f"is not of type {error.validator_value!r}"
        return f"{where or '(span)'}: {text}"[:300]


class IngestService:
    def __init__(
        self,
        store: Store,
        prices: PriceTable,
        validator: SpanValidator,
        metrics: Metrics,
        max_batch_spans: int = 1000,
        clock: Callable[[], datetime] | None = None,
        message_schema: dict[str, Any] | None = None,
    ) -> None:
        self._message = Draft202012Validator(message_schema) if message_schema else None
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
        events: dict[str, list[OutboxEvent]] = {}
        received = self.clock()
        for index, span in enumerate(body["spans"]):
            errors = self.validator.span_errors(span)
            if not errors:
                row = self._row(span, resource, received)
                try:
                    events.setdefault(row.span_id, self._events_for(row))
                except ValidationError as exc:
                    errors = [f"span.ingested message: {exc.message}"[:300]]
            if errors:
                span_id = span.get("span_id") if isinstance(span, dict) else None
                if not isinstance(span_id, str) or unstorable(span_id):
                    span_id = None
                result.rejected.append({"index": index, "span_id": span_id and span_id[:64], "errors": errors})
                self.metrics.spans_rejected.inc()
                continue
            rows.append(row)
        new = self.store.insert_spans(rows, lambda r: events[r.span_id]) if rows else set()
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
            try:
                hook()
            except Exception as exc:  # the spans are stored; the relay's next pass picks their events up
                log.warning("work after the ingest failed, it is tried again later", extra={"error": str(exc)})
        return result

    def _row(self, span: dict[str, Any], resource: dict[str, Any], received: datetime) -> SpanRow:
        attrs = dict(span["attributes"])
        for key, value in resource.items():
            attrs.setdefault(key, value)  # the span's own value wins over the batch resource
        kind = span["kind"]
        model = attrs.get("gen_ai.request.model") if kind == "llm" else None
        tokens_in, tokens_out = _int(attrs.get("gen_ai.usage.input_tokens")), _int(attrs.get("gen_ai.usage.output_tokens"))
        cost = self.prices.cost_of_call(attrs) if kind == "llm" else None
        start, end = int(span["start_time_unix_nano"]), int(span["end_time_unix_nano"])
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
            input_tokens=tokens_in,
            output_tokens=tokens_out,
            cost_usd=cost,
            attributes=attrs,
            received_at=received,
        )

    def _events_for(self, row: SpanRow) -> list[OutboxEvent]:
        """The row's outbox events; ValidationError when a message does not match its schema."""
        message = span_ingested_message(row)
        if self._message is not None:
            self._message.validate(message)
        return [
            OutboxEvent(
                SPANS_TOPIC,
                row.trace_id,
                message,
                {"schema-version": "1", "correlation-id": correlation_id.get() or row.trace_id},
            )
        ]

    def _count(self, row: SpanRow) -> None:
        """Counters of one span that was really stored."""
        app, route = self.metrics.app_label(row.app), self.metrics.route_label(row.route)
        model = self.metrics.model_label(row.model)
        self.metrics.spans_ingested.labels(app=app, route=route, model=model, status=row.status).inc()
        if row.kind != "llm":
            return
        self.metrics.llm_latency.labels(route=route, model=model).observe(row.duration_ms / 1000)
        self.metrics.tokens.labels(model=model, direction="input").inc(row.input_tokens or 0)
        self.metrics.tokens.labels(model=model, direction="output").inc(row.output_tokens or 0)
        if row.cost_usd is not None:
            self.metrics.cost.labels(app=app, model=model).inc(float(row.cost_usd))
        else:
            self.metrics.unpriced.labels(model=model).inc()
            log.warning(
                "model missing from the price table, cost left null",
                extra={"model": row.model, "response_model": row.attributes.get("gen_ai.response.model")},
            )


def _int(value: Any) -> int | None:
    """JSON Schema counts 100.0 as an integer; the store and the arithmetic want an int."""
    return None if value is None else int(value)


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
        new = self.store.insert_evals(rows)
        for r in new:  # a redelivered message stores nothing and counts nothing
            self.metrics.eval_results.labels(evaluator=r.evaluator, result="pass" if r.passed else "fail").inc()
        failed = [r.evaluator for r in rows if not r.passed]
        log.info(
            "span evaluated",
            extra={"span_id": view.span_id, "route": view.route, "results": len(rows), "failed": failed, "stored": len(new)},
        )
        return len(new)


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
