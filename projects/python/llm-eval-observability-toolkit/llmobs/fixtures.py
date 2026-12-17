# A span batch produced by this SDK with fixed ids and a simulated clock: an agent call with a
# retrieval step, a tool call and an LLM call (with personal data in the prompt and completion,
# redacted by the SDK), and a failed LLM call. Written to tests/fixtures/spans_from_python_sdk.json
# for the Java implementation's wire compatibility test and checked by this project's tests.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from llmobs import __version__
from llmobs.sdk.instrument import InstrumentedLLM
from llmobs.sdk.providers import ChatRequest, ChatResult, ProviderError
from llmobs.sdk.redaction import Redactor
from llmobs.sdk.tracer import SimClock, Tracer
from llmobs.settings import Settings
from llmobs.util import DeterministicIds, dt_to_ns


class _Capture:
    def __init__(self) -> None:
        self.spans: list[dict[str, Any]] = []

    def export(self, span: dict[str, Any]) -> None:
        self.spans.append(span)


class _ScriptedProvider:
    """Fixed replies with fixed latencies; the second call fails like a rate-limited provider."""

    system = "standin"

    def __init__(self, clock: SimClock) -> None:
        self.clock = clock
        self.calls = 0

    def complete(self, request: ChatRequest) -> ChatResult:
        self.calls += 1
        self.clock.advance_ms(840 if self.calls == 1 else 120)
        if self.calls == 2:
            raise ProviderError("stand-in provider rate limited the call", "rate_limit", 429)
        text = (
            "Your order BF-2041 shipped on November 28 under tracking PW88213. "
            "We also emailed the details to dana.reyes" + "@" + "example.org."
        )
        return ChatResult(
            text=text,
            input_tokens=96,
            output_tokens=31,
            response_model=request.model,
            finish_reason="stop",
            tokens_estimated=True,
        )


def sdk_span_batch(settings: Settings | None = None) -> dict[str, Any]:
    settings = settings or Settings.from_env()
    clock = SimClock(dt_to_ns(datetime(2026, 12, 1, 12, 0, tzinfo=UTC)))
    capture = _Capture()
    tracer = Tracer(capture, clock=clock, ids=DeterministicIds("python-sdk-fixture"))
    llm = InstrumentedLLM(_ScriptedProvider(clock), tracer, Redactor.from_config(settings.paths.evaluators))
    docs = ["BF-2041: shipped 2026-11-28 via Parcelway, tracking PW88213."]
    with tracer.span("agent support-bot", "agent", {"app.name": "support-bot", "app.route": "support.answer"}):
        with tracer.span("retrieve orders", "retrieval", {"llmobs.retrieval.documents": docs}):
            clock.advance_ms(35)
        with tracer.span("tool lookup_order", "tool", {"tool.name": "lookup_order"}):
            clock.advance_ms(22)
        llm.chat(
            ChatRequest(prompt="Customer (call me at 415-555-0187): where is order BF-2041?", model="standin-pro"),
            app="support-bot",
            route="support.answer",
            user_id="user-7",
            documents=docs,
        )
        clock.advance_ms(5)
    try:
        llm.chat(
            ChatRequest(prompt="Extract the invoice fields.", model="standin-lite"),
            app="invoice-extractor",
            route="extract.invoice",
        )
    except ProviderError:
        pass
    return {
        "resource": {"service.name": "python-sdk-fixture", "sdk.name": "llmobs-python", "sdk.version": __version__},
        "spans": capture.spans,
    }
