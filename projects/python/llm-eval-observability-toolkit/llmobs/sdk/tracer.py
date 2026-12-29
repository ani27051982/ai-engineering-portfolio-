# Tracer and spans with context propagation through contextvars, so a span started inside
# another (an agent call, its tool calls, a retrieval step and the LLM call) gets the right
# trace id and parent without the caller passing them around.
#
# A finished span is cleaned before anything else sees it (llmobs.sdk.sanitise): personal data in every
# text is redacted, content is left out when capture is off, values are cut to the wire format's limits.
#
# Clocks are injectable: WallClock for live traffic, SimClock for the demo and offline runs,
# where spans carry simulated times and a stand-in model advances the clock by its latency.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import contextvars
import logging
import os
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any, Protocol

from llmobs.sdk.redaction import Redactor
from llmobs.sdk.sanitise import MAX_MESSAGE, MAX_NAME, clean_attributes, clean_text, fit_span
from llmobs.util import DeterministicIds

log = logging.getLogger("llmobs.sdk")

KINDS = ("llm", "tool", "retrieval", "agent", "chain")
_current: contextvars.ContextVar[Span | None] = contextvars.ContextVar("llmobs_current_span", default=None)


class Clock(Protocol):
    def now_ns(self) -> int: ...


class WallClock:
    def now_ns(self) -> int:
        return time.time_ns()


class SimClock:
    """A clock that only moves when told to; thread-safe so a stand-in can advance it."""

    def __init__(self, start_ns: int) -> None:
        self._now = start_ns
        self._lock = threading.Lock()

    def now_ns(self) -> int:
        with self._lock:
            return self._now

    def set(self, ns: int) -> None:
        with self._lock:
            self._now = ns

    def advance_ms(self, ms: float) -> None:
        with self._lock:
            self._now += int(round(ms * 1_000_000))


class RandomIds:
    def trace_id(self) -> str:
        return os.urandom(16).hex()

    def span_id(self) -> str:
        return os.urandom(8).hex()


class Span:
    """One unit of work. Attributes follow the OpenTelemetry GenAI names (gen_ai.*)."""

    def __init__(
        self,
        tracer: Tracer,
        name: str,
        kind: str,
        trace_id: str,
        span_id: str,
        parent_span_id: str | None,
        start_ns: int,
        attributes: dict[str, Any],
    ) -> None:
        if kind not in KINDS:
            raise ValueError(f"span kind must be one of {KINDS}, got {kind!r}")
        self._tracer = tracer
        self.name = name
        self.kind = kind
        self.trace_id = trace_id
        self.span_id = span_id
        self.parent_span_id = parent_span_id
        self.start_ns = start_ns
        self.end_ns: int | None = None
        self.attributes: dict[str, Any] = dict(attributes)
        self.status_code = "UNSET"
        self.status_message: str | None = None

    def set_attribute(self, key: str, value: Any) -> None:
        if value is not None:
            self.attributes[key] = value

    def set_attributes(self, values: dict[str, Any]) -> None:
        for key, value in values.items():
            self.set_attribute(key, value)

    def set_status(self, code: str, message: str | None = None) -> None:
        self.status_code = code
        self.status_message = message

    def record_error(self, exc: BaseException, error_type: str | None = None) -> None:
        try:
            message = str(exc)
        except Exception:  # an exception that cannot describe itself must not replace the app's error
            message = type(exc).__name__
        self.set_status("ERROR", message)  # redacted and cut when the span ends
        self.attributes["error.type"] = error_type or type(exc).__name__

    def end(self, end_ns: int | None = None) -> None:
        if self.end_ns is not None:
            return  # ending twice is a no-op, as in OpenTelemetry
        self.end_ns = end_ns if end_ns is not None else self._tracer.clock.now_ns()
        if self.status_code == "UNSET":
            self.status_code = "OK"
        self._tracer._finish(self)

    def to_dict(self) -> dict[str, Any]:
        """The span in the wire format of schemas/span.v1.schema.json."""
        status: dict[str, Any] = {"code": self.status_code}
        if self.status_message:
            status["message"] = self.status_message
        return {
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": self.parent_span_id,
            "name": self.name,
            "kind": self.kind,
            "start_time_unix_nano": self.start_ns,
            "end_time_unix_nano": self.end_ns if self.end_ns is not None else self.start_ns,
            "status": status,
            "attributes": dict(self.attributes),
        }


class Tracer:
    """Creates spans and hands finished ones to the exporter."""

    def __init__(
        self,
        exporter: Any,
        *,
        clock: Clock | None = None,
        ids: RandomIds | DeterministicIds | None = None,
        default_attributes: dict[str, Any] | None = None,
        redactor: Redactor | None = None,
        capture_content: bool = True,
    ) -> None:
        self.exporter = exporter
        self.redactor = redactor or Redactor.default()
        self.capture_content = capture_content  # False: no prompt, completion or document on any span
        self.clock: Clock = clock or WallClock()
        self.ids = ids or RandomIds()
        self.default_attributes = dict(default_attributes or {})
        self.on_finish: list[Callable[[Span], None]] = []

    @staticmethod
    def current_span() -> Span | None:
        return _current.get()

    def start_span(
        self,
        name: str,
        kind: str,
        attributes: dict[str, Any] | None = None,
        start_ns: int | None = None,
        parent: Span | None = None,
    ) -> Span:
        parent = parent if parent is not None else _current.get()
        trace_id = parent.trace_id if parent else self.ids.trace_id()
        attrs = dict(self.default_attributes)
        if parent is not None:
            # app and route tags flow down the tree so every child is attributed like its root.
            for key in ("app.name", "app.route", "user.id", "llmobs.run_id", "llmobs.variant"):
                if key in parent.attributes:
                    attrs[key] = parent.attributes[key]
        attrs.update(attributes or {})
        return Span(
            self,
            name,
            kind,
            trace_id,
            self.ids.span_id(),
            parent.span_id if parent else None,
            start_ns if start_ns is not None else self.clock.now_ns(),
            attrs,
        )

    @contextmanager
    def span(self, name: str, kind: str, attributes: dict[str, Any] | None = None) -> Iterator[Span]:
        """Start a span, make it current for the block, end it on exit (recording any exception)."""
        span = self.start_span(name, kind, attributes)
        token = _current.set(span)
        try:
            yield span
        except BaseException as exc:
            if span.status_code != "ERROR":
                span.record_error(exc)
            raise
        finally:
            _current.reset(token)
            span.end()

    def _finish(self, span: Span) -> None:
        try:
            span.name = clean_text(span.name, MAX_NAME, self.redactor) or span.kind
            if span.status_message:
                span.status_message = clean_text(span.status_message, MAX_MESSAGE, self.redactor)
            span.attributes = clean_attributes(span.attributes, self.redactor, self.capture_content)
            wire = span.to_dict()
            fit_span(wire)
            span.attributes = dict(wire["attributes"])
        except Exception:  # never export a span that could not be cleaned, and never crash the app
            log.exception("span could not be prepared for export, dropped")
            return
        for hook in self.on_finish:
            hook(span)
        self.exporter.export(wire)
