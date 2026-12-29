# What the SDK promises the application it runs in: no personal data leaves the process, no span or
# collector outage crashes or blocks it, spans survive an outage as long as the queue has room, and
# what is exported is within the collector's limits.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import time
from datetime import datetime

import httpx
import pytest

from llmobs.sdk.exporter import BatchSpanExporter, HttpTransport
from llmobs.sdk.instrument import InstrumentedLLM, pseudonymous_user
from llmobs.sdk.providers import AnthropicProvider, ChatRequest, OpenAIProvider, ProviderError
from llmobs.sdk.redaction import Redactor
from llmobs.sdk.tracer import Tracer
from tests.test_sdk import Capture, FixedProvider, make_tracer

MAIL = "jo" + "@" + "example.com"
CARD = "4111 1111 1111 1111"


@pytest.fixture
def redactor(settings) -> Redactor:
    return Redactor.from_config(settings.paths.evaluators)


# ---------------------------------------------------------------- redaction at export


def test_no_personal_data_leaves_on_any_span():
    tracer, capture, _ = make_tracer()
    with pytest.raises(LookupError), tracer.span(f"mail {MAIL}", "tool", {"tool.arguments": f"to={MAIL}"}) as span:
        span.set_attribute("notes", [f"card {CARD}", "fine"])
        span.set_attribute("user.id", MAIL)
        raise LookupError(f"no customer {MAIL}, card {CARD}")
    exported = capture.spans[0]
    text = json.dumps(exported)
    assert "@" not in text and "4111" not in text
    assert exported["status"]["message"].startswith("no customer [REDACTED:EMAIL]")
    assert exported["attributes"]["user.id"] == pseudonymous_user(MAIL)
    assert exported["attributes"]["notes"] == ["card [REDACTED:CARD]", "fine"]


def test_personal_data_masked_at_export_is_counted_for_the_leak_check(platform, redactor):
    """A completion set by hand on a span is redacted like the client's, so pii_leak must hear of it too."""
    tracer, capture, _ = make_tracer()
    attributes = {"gen_ai.completion": f"write to {MAIL} or {MAIL}", "gen_ai.prompt": f"I am {MAIL}"}
    tracer.span("by hand", "llm", attributes).__enter__().end()
    tracer.span("half counted", "llm", attributes | {"llmobs.redactions.completion": 1}).__enter__().end()
    tracer.span("nothing found", "llm", {"gen_ai.completion": "fine"}).__enter__().end()
    first, second, third = (s["attributes"] for s in capture.spans)
    assert "@" not in json.dumps(capture.spans)
    assert (first["llmobs.redactions.completion"], first["llmobs.redactions.prompt"]) == (2, 1)
    assert second["llmobs.redactions.completion"] == 3
    assert third["llmobs.redactions.completion"] == 0


def test_an_error_text_is_cut_after_the_redaction():
    tracer, capture, _ = make_tracer()
    with pytest.raises(RuntimeError), tracer.span("t", "tool"):
        raise RuntimeError("x" * 1015 + " " + CARD)  # a cut at 1024 first would leave half a card number
    assert "4111" not in capture.spans[0]["status"]["message"]


def test_without_content_capture_the_documents_stay_out_too(redactor):
    tracer, capture, _ = make_tracer()
    llm = InstrumentedLLM(FixedProvider(), tracer, redactor, capture_content=False)
    with tracer.span("retrieve", "retrieval", {"llmobs.retrieval.documents": ["secret doc"]}):
        llm.chat(ChatRequest("secret", "m"), documents=["secret doc"])
    assert len(capture.spans) == 2 and "secret" not in json.dumps(capture.spans)


@pytest.mark.parametrize(
    ("text", "redacted", "count"),
    [
        ("card 4111 1111 1111 1111 12/27", "card [REDACTED:CARD] 12/27", 1),
        ("order 1234567 4111 1111 1111 1111.", "order 1234567 [REDACTED:CARD].", 1),
        ("order 1234567890 at 1796083200", "order 1234567890 at 1796083200", 0),
        ("call 415-555-0187 or +14155550187 or (415) 5550187", "call " + " or ".join(["[REDACTED:PHONE]"] * 3), 3),
    ],
)
def test_cards_beside_other_digits_and_plain_numbers(redactor, text, redacted, count):
    assert redactor.redact(text) == (redacted, count)


def test_redaction_time_grows_linearly(redactor):
    started = time.perf_counter()
    redactor.redact("a" * 100_000)
    redactor.redact("1 " * 50_000)
    assert time.perf_counter() - started < 2.0  # the unbounded email pattern alone took about 8 s
    assert redactor.redact("a" * 100_000 + " " + MAIL)[1] == 1


# ---------------------------------------------------------------- nothing the collector must refuse


def test_odd_values_are_converted_and_long_texts_cut(platform):
    from llmobs.sdk.exporter import InProcessTransport

    exporter = BatchSpanExporter(InProcessTransport(platform.ingest), background=False)
    tracer = Tracer(exporter)
    with tracer.span("n" * 500, "tool") as span:
        span.set_attributes({"when": datetime(2026, 12, 1), "ids": {7}, "ratio": float("nan"), "nul": "a\x00b\ud800"})
    with tracer.span("chain", "chain", {"notes": ["é" * 8192] * 100, "tool.name": "t" * 300}):
        pass
    for i in range(3):
        with tracer.span(f"tool {i}", "tool"):
            pass
    assert exporter.flush() is True
    assert (exporter.sent, exporter.rejected, exporter.dropped) == (5, 0, 0)


def test_a_value_json_cannot_write_costs_only_its_own_batch():
    seen: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(len(json.loads(request.content)["spans"]))
        return httpx.Response(200, json={"accepted": seen[-1], "duplicates": 0, "rejected": []})

    transport = HttpTransport("http://c", client=httpx.Client(transport=httpx.MockTransport(handler)))
    exporter = BatchSpanExporter(transport, background=False, max_batch=2)
    exporter.export({"span_id": "1", "attributes": {"when": datetime(2026, 12, 1)}})
    for i in range(3):
        exporter.export({"span_id": str(i)})
    exporter.flush()
    assert (exporter.sent, exporter.dropped, exporter.queued()) == (2, 2, 0)


# ---------------------------------------------------------------- outages


def collector(answers: list[httpx.Response], sizes: list[int] | None = None) -> HttpTransport:
    """A collector that gives the listed answers, then accepts everything."""

    def handler(request: httpx.Request) -> httpx.Response:
        spans = json.loads(request.content)["spans"]
        if sizes is not None:
            sizes.append(len(spans))
        if answers:
            return answers.pop(0)
        return httpx.Response(200, json={"accepted": len(spans), "duplicates": 0, "rejected": []})

    return HttpTransport("http://collector", client=httpx.Client(transport=httpx.MockTransport(handler)))


def test_retry_after_is_honoured_and_nothing_is_lost():
    waits: list[float] = []
    limited = [httpx.Response(429, headers={"Retry-After": "5"}) for _ in range(3)]
    exporter = BatchSpanExporter(collector(limited), background=False, sleep=waits.append)
    exporter.export({"span_id": "1"})
    exporter.flush()
    assert waits == [5.0, 5.0, 5.0] and (exporter.sent, exporter.dropped) == (1, 0)


def test_an_outage_keeps_the_queue_and_its_order():
    down = [httpx.Response(503) for _ in range(8)]
    exporter = BatchSpanExporter(collector(down), background=False, max_queue=5, max_batch=2, sleep=lambda s: None)
    for i in range(5):
        exporter.export({"span_id": str(i)})
    assert exporter.flush() is False and exporter.flush() is False
    assert (exporter.queued(), exporter.dropped) == (5, 0)
    exporter.export({"span_id": "5"})
    assert [s["span_id"] for s in exporter._queue] == ["1", "2", "3", "4", "5"]  # the oldest makes room
    assert exporter.flush() is True and (exporter.sent, exporter.dropped) == (5, 1)


def test_spans_put_back_into_a_full_queue_drop_the_oldest():
    exporter = BatchSpanExporter(collector([]), background=False, max_queue=3)
    exporter.export({"span_id": "new"})
    exporter._put_back([{"span_id": str(i)} for i in range(4)])
    assert [s["span_id"] for s in exporter._queue] == ["2", "3", "new"] and exporter.dropped == 2


def test_a_batch_that_is_too_large_is_sent_in_halves():
    sizes: list[int] = []
    exporter = BatchSpanExporter(collector([httpx.Response(413), httpx.Response(413)], sizes), background=False)
    for i in range(4):
        exporter.export({"span_id": str(i)})
    exporter.flush()
    assert sizes == [4, 2, 1, 1, 2] and (exporter.sent, exporter.dropped) == (4, 0)


def test_an_answer_that_is_not_the_collectors_is_retried():
    page = httpx.Response(200, text="<html>sign in</html>")
    exporter = BatchSpanExporter(collector([page]), background=False, sleep=lambda s: None)
    exporter.export({"span_id": "1"})
    exporter.flush()
    assert (exporter.sent, exporter.dropped) == (1, 0)


def test_the_background_exporter_does_not_spin_during_an_outage():
    sizes: list[int] = []
    exporter = BatchSpanExporter(
        collector([httpx.Response(503)] * 1000, sizes), flush_interval_s=0.05, max_batch=1, max_attempts=1, backoff_s=0.05
    )
    for i in range(20):
        exporter.export({"span_id": str(i)})
    time.sleep(0.5)
    assert 2 <= len(sizes) <= 8  # one try per pause, not one per waiting span
    exporter.shutdown()
    assert exporter.dropped == 20


# ---------------------------------------------------------------- provider adapters


def test_anthropic_adapter_sends_no_sampling_values_and_reads_only_text_blocks():
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(json.loads(request.content))
        content = [{"type": "thinking", "thinking": "hm"}, {"type": "text", "text": "a"}, {"type": "text", "text": "b"}]
        return httpx.Response(200, json={"model": "m", "stop_reason": "end_turn", "content": content})

    provider = AnthropicProvider("k", transport=httpx.MockTransport(handler))
    tracer = Tracer(capture := Capture())
    result = InstrumentedLLM(provider, tracer).chat(ChatRequest("hi", "m", temperature=0.7))
    assert not {"temperature", "top_p", "top_k"} & set(seen)
    assert result.text == "ab"
    assert "gen_ai.request.temperature" not in capture.spans[0]["attributes"]


@pytest.mark.parametrize("provider", [OpenAIProvider, AnthropicProvider])
def test_an_answer_that_is_no_completion_is_a_provider_error(provider):
    for response in (httpx.Response(200, text="<html>"), httpx.Response(200, json={"odd": 1})):
        adapter = provider("k", transport=httpx.MockTransport(lambda request, r=response: r))
        with pytest.raises(ProviderError) as err:
            adapter.complete(ChatRequest("hi", "m"))
        assert err.value.error_type == "bad_response" and err.value.retryable
