# Unit tests of the instrumentation SDK: nested spans and context propagation, GenAI attributes,
# PII redaction, the batching exporter (drop-oldest queue, retries, refused batches) and the real
# provider adapters against mocked HTTP transports.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import threading

import httpx
import pytest

from llmobs.sdk.exporter import BatchSpanExporter, FatalExportError, HttpTransport, RetryableExportError
from llmobs.sdk.instrument import InstrumentedLLM, pseudonymous_user
from llmobs.sdk.providers import AnthropicProvider, ChatRequest, ChatResult, OpenAIProvider, ProviderError
from llmobs.sdk.redaction import Redactor, luhn_ok
from llmobs.sdk.tracer import SimClock, Tracer
from llmobs.util import DeterministicIds
from tests.conftest import DAY_NS


class Capture:
    def __init__(self) -> None:
        self.spans: list[dict] = []

    def export(self, span: dict) -> None:
        self.spans.append(span)


class FixedProvider:
    system = "standin"

    def __init__(self, text: str = "Done.", clock: SimClock | None = None, fail: bool = False) -> None:
        self.text, self.clock, self.fail = text, clock, fail

    def complete(self, request: ChatRequest) -> ChatResult:
        if self.clock:
            self.clock.advance_ms(250)
        if self.fail:
            raise ProviderError("provider answered 429", "rate_limit", 429)
        return ChatResult(self.text, 12, 4, request.model + "-2026", "stop")


@pytest.fixture
def redactor(settings) -> Redactor:
    return Redactor.from_config(settings.paths.evaluators)


def make_tracer() -> tuple[Tracer, Capture, SimClock]:
    capture, clock = Capture(), SimClock(DAY_NS)
    return Tracer(capture, clock=clock, ids=DeterministicIds("t")), capture, clock


# ---------------------------------------------------------------- tracer


def test_nested_spans_share_the_trace_and_inherit_tags():
    tracer, capture, clock = make_tracer()
    with tracer.span("agent", "agent", {"app.name": "a", "app.route": "r"}) as agent:
        with tracer.span("tool", "tool") as tool:
            clock.advance_ms(10)
            assert Tracer.current_span() is tool
        assert Tracer.current_span() is agent
    assert Tracer.current_span() is None
    tool_d, agent_d = capture.spans
    assert tool_d["trace_id"] == agent_d["trace_id"]
    assert tool_d["parent_span_id"] == agent_d["span_id"] and agent_d["parent_span_id"] is None
    assert tool_d["attributes"]["app.route"] == "r"
    assert tool_d["end_time_unix_nano"] - tool_d["start_time_unix_nano"] == 10_000_000
    assert agent_d["status"] == {"code": "OK"}


def test_context_is_isolated_per_thread():
    tracer, capture, _ = make_tracer()
    seen = {}

    def worker() -> None:
        seen["parent"] = Tracer.current_span()

    with tracer.span("outer", "chain"):
        t = threading.Thread(target=worker)
        t.start()
        t.join()
    assert seen["parent"] is None


def test_exception_marks_span_error_and_propagates():
    tracer, capture, _ = make_tracer()
    with pytest.raises(KeyError), tracer.span("chain", "chain"):
        raise KeyError("boom")
    assert capture.spans[0]["status"]["code"] == "ERROR"
    assert capture.spans[0]["attributes"]["error.type"] == "KeyError"


def test_bad_kind_is_refused():
    tracer, _, _ = make_tracer()
    with pytest.raises(ValueError):
        tracer.start_span("x", "database")


# ---------------------------------------------------------------- redaction


def test_redaction_of_cards_emails_and_phones(redactor):
    text = "Card 4111 1111 1111 1111, mail dana" + "@" + "example.org, call (415) 555-0187 about order 1234567890123."
    redacted, n = redactor.redact(text)
    assert n == 3
    assert "[REDACTED:CARD]" in redacted and "[REDACTED:EMAIL]" in redacted and "[REDACTED:PHONE]" in redacted
    assert "1234567890123" in redacted  # fails the Luhn check, so not a card


def test_luhn():
    assert luhn_ok("4111111111111111")
    assert not luhn_ok("4111111111111112")


def test_find_reports_kinds(redactor):
    assert [k for k, _ in redactor.find("reach me at +1 415.555.0134")] == ["phone"]
    assert redactor.find("no personal data here") == []


# ---------------------------------------------------------------- instrumented client


def test_llm_span_has_genai_attributes_and_redacted_content(redactor):
    tracer, capture, clock = make_tracer()
    llm = InstrumentedLLM(FixedProvider("Sure, I emailed jo" + "@" + "example.com.", clock), tracer, redactor)
    llm.chat(
        ChatRequest("My card is 4111-1111-1111-1111", "standin-pro"),
        app="a",
        route="r",
        user_id="user-9",
        documents=["doc one"],
    )
    attrs = capture.spans[0]["attributes"]
    assert attrs["gen_ai.system"] == "standin" and attrs["gen_ai.operation.name"] == "chat"
    assert attrs["gen_ai.request.model"] == "standin-pro" and attrs["gen_ai.response.model"] == "standin-pro-2026"
    assert (attrs["gen_ai.usage.input_tokens"], attrs["gen_ai.usage.output_tokens"]) == (12, 4)
    assert attrs["gen_ai.response.finish_reasons"] == ["stop"]
    assert attrs["gen_ai.prompt"] == "My card is [REDACTED:CARD]" and attrs["llmobs.redactions.prompt"] == 1
    assert "[REDACTED:EMAIL]" in attrs["gen_ai.completion"] and attrs["llmobs.redactions.completion"] == 1
    assert attrs["user.id"] == pseudonymous_user("user-9") != "user-9"
    assert len(attrs["user.id"]) == 16
    assert attrs["llmobs.retrieval.documents"] == ["doc one"]
    assert capture.spans[0]["end_time_unix_nano"] - capture.spans[0]["start_time_unix_nano"] == 250_000_000


def test_failed_llm_call_records_error_span(redactor):
    tracer, capture, clock = make_tracer()
    llm = InstrumentedLLM(FixedProvider(clock=clock, fail=True), tracer, redactor)
    with pytest.raises(ProviderError):
        llm.chat(ChatRequest("hi", "standin-lite"))
    span = capture.spans[0]
    assert span["status"]["code"] == "ERROR" and span["attributes"]["error.type"] == "rate_limit"
    assert "gen_ai.usage.input_tokens" not in span["attributes"]


def test_content_capture_can_be_switched_off(redactor):
    tracer, capture, _ = make_tracer()
    InstrumentedLLM(FixedProvider(), tracer, redactor, capture_content=False).chat(ChatRequest("secret", "m"))
    assert "gen_ai.prompt" not in capture.spans[0]["attributes"]
    assert "gen_ai.completion" not in capture.spans[0]["attributes"]


# ---------------------------------------------------------------- exporter


class FlakyTransport:
    def __init__(self, failures: int = 0, fatal: bool = False, rejected: int = 0) -> None:
        self.failures, self.fatal, self.rejected = failures, fatal, rejected
        self.batches: list[dict] = []

    def send(self, payload: dict) -> dict:
        if self.fatal:
            raise FatalExportError("401")
        if self.failures:
            self.failures -= 1
            raise RetryableExportError("503")
        self.batches.append(payload)
        return {
            "accepted": len(payload["spans"]) - self.rejected,
            "duplicates": 0,
            "rejected": [{"index": 0, "errors": ["bad"]}] * self.rejected,
        }

    def close(self) -> None:
        pass


def test_exporter_batches_and_sends_resource():
    transport = FlakyTransport()
    exporter = BatchSpanExporter(transport, service_name="svc", max_batch=2, background=False)
    for i in range(5):
        exporter.export({"span_id": str(i)})
    exporter.flush()
    assert [len(b["spans"]) for b in transport.batches] == [2, 2, 1]
    assert transport.batches[0]["resource"]["service.name"] == "svc"
    assert exporter.sent == 5 and exporter.dropped == 0


def test_exporter_drops_oldest_when_full_and_counts():
    transport = FlakyTransport()
    exporter = BatchSpanExporter(transport, max_queue=3, background=False)
    for i in range(5):
        exporter.export({"span_id": str(i)})
    assert exporter.dropped == 2
    exporter.flush()
    assert [s["span_id"] for s in transport.batches[0]["spans"]] == ["2", "3", "4"]


def test_exporter_retries_with_backoff_then_keeps_the_batch_until_shutdown():
    sleeps: list[float] = []
    ok = FlakyTransport(failures=2)
    exporter = BatchSpanExporter(ok, background=False, backoff_s=0.1, sleep=sleeps.append)
    exporter.export({"span_id": "1"})
    exporter.flush()
    assert sleeps == [0.1, 0.2] and exporter.sent == 1
    dead = FlakyTransport(failures=99)
    exporter = BatchSpanExporter(dead, background=False, max_attempts=3, sleep=lambda s: None)
    exporter.export({"span_id": "1"})
    assert exporter.flush() is False
    assert (exporter.dropped, exporter.sent, exporter.queued()) == (0, 0, 1)  # kept for the next flush
    exporter.shutdown()
    assert (exporter.dropped, exporter.queued()) == (1, 0)


def test_exporter_counts_refused_and_rejected_spans():
    exporter = BatchSpanExporter(FlakyTransport(fatal=True), background=False)
    exporter.export({"span_id": "1"})
    exporter.flush()
    assert exporter.dropped == 1
    exporter = BatchSpanExporter(FlakyTransport(rejected=1), background=False)
    exporter.export({"span_id": "1"})
    exporter.export({"span_id": "2"})
    exporter.flush()
    assert (exporter.sent, exporter.rejected) == (1, 1)


def test_background_exporter_flushes_on_shutdown():
    transport = FlakyTransport()
    exporter = BatchSpanExporter(transport, flush_interval_s=10)
    exporter.export({"span_id": "1"})
    exporter.shutdown()
    assert transport.batches and exporter.queued() == 0


def test_http_transport_maps_status_codes():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-API-Key"] == "k1"
        code = {"/a/v1/traces": 200, "/b/v1/traces": 429, "/c/v1/traces": 401}[request.url.path]
        return httpx.Response(code, json={"accepted": 1, "duplicates": 0, "rejected": []})

    def transport(base: str) -> HttpTransport:
        return HttpTransport(f"http://collector/{base}", "k1", client=httpx.Client(transport=httpx.MockTransport(handler)))

    assert transport("a").send({"spans": []})["accepted"] == 1
    with pytest.raises(RetryableExportError):
        transport("b").send({"spans": []})
    with pytest.raises(FatalExportError):
        transport("c").send({"spans": []})


# ---------------------------------------------------------------- real adapters, mocked


def test_openai_adapter_request_and_response():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["body"] = json.loads(request.content)
        seen["auth"] = request.headers["Authorization"]
        return httpx.Response(
            200,
            json={
                "model": "gpt-4o-mini-2024",
                "choices": [{"message": {"content": "hello"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 9, "completion_tokens": 2},
            },
        )

    provider = OpenAIProvider("sk-test", transport=httpx.MockTransport(handler))
    result = provider.complete(ChatRequest("hi", "gpt-4o-mini", system="be brief", max_tokens=20))
    assert seen["auth"] == "Bearer sk-test"
    assert seen["body"]["messages"] == [{"role": "system", "content": "be brief"}, {"role": "user", "content": "hi"}]
    assert (result.text, result.input_tokens, result.output_tokens, result.response_model) == (
        "hello",
        9,
        2,
        "gpt-4o-mini-2024",
    )


def test_anthropic_adapter_request_and_errors():
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        if body["model"] == "overloaded":
            return httpx.Response(529, json={})
        assert request.headers["x-api-key"] == "ak" and request.headers["anthropic-version"] == "2023-06-01"
        assert body["system"] == "sys"
        return httpx.Response(
            200,
            json={
                "model": body["model"],
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "ok"}],
                "usage": {"input_tokens": 5, "output_tokens": 1},
            },
        )

    provider = AnthropicProvider("ak", transport=httpx.MockTransport(handler))
    result = provider.complete(ChatRequest("hi", "claude-sonnet-5-5", system="sys"))
    assert (result.text, result.finish_reason, result.output_tokens) == ("ok", "end_turn", 1)
    with pytest.raises(ProviderError) as err:
        provider.complete(ChatRequest("hi", "overloaded"))
    assert err.value.error_type == "server_error"
