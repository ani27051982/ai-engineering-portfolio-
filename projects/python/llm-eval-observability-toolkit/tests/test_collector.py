# Unit tests of the collector (validation per span, idempotency, pricing, outbox events), the
# in-process bus and outbox relay, the Kafka consumer's retry and dead-letter logic with fakes,
# and the alert engine's state machine on hand-made spans.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import threading
from collections import deque
from datetime import timedelta
from decimal import Decimal

import pytest
from jsonschema import Draft202012Validator

from llmobs.alerts import AlertEngine, alert_id
from llmobs.bus import InProcessBus, OnlineEvalConsumer, OutboxRelay
from llmobs.collector import BadBatch, BatchTooLarge
from llmobs.config import AlertConfig, AlertRule
from llmobs.redis_support import MemoryRateLimiter
from llmobs.store.base import OutboxEvent
from llmobs.util import ns_to_dt
from tests.conftest import DAY_NS, ROOT, hex_id, make_span

SCHEMAS = ROOT / "schemas"


def schema(name: str) -> Draft202012Validator:
    return Draft202012Validator(json.loads((SCHEMAS / name).read_text()))


# ---------------------------------------------------------------- collector


def test_valid_batch_is_stored_priced_and_evaluated(platform):
    result = platform.ingest.ingest_batch(
        {
            "resource": {"service.name": "svc"},
            "spans": [
                make_span(
                    span_id=hex_id(1, 16),
                    route="extract.invoice",
                    app=None,
                    completion='{"invoice_number":"A","vendor":"V","total":1,"currency":"USD","due_date":"2027-01-01"}',
                )
            ],
        }
    )
    assert result.to_dict() == {"accepted": 1, "duplicates": 0, "rejected": []}
    row = platform.store.get_trace("a" * 32)[0]
    assert row.app == "svc"  # falls back to the batch resource
    assert row.cost_usd == Decimal("0.00045000")
    assert row.attributes["service.name"] == "svc"
    names = {e.evaluator for e in platform.store.evals_for_trace("a" * 32)}
    assert names == {"json_schema", "pii_leak", "latency_slo"}  # extract.invoice samples every trace
    assert platform.store.outbox_pending() == 0  # relayed into the in-process bus


def test_bad_spans_are_rejected_one_by_one(platform):
    good = make_span(span_id=hex_id(1, 16))
    backwards = make_span(span_id=hex_id(2, 16))
    backwards["end_time_unix_nano"] = backwards["start_time_unix_nano"] - 1
    no_usage = make_span(span_id=hex_id(3, 16), tokens=(1, 1))
    del no_usage["attributes"]["gen_ai.usage.output_tokens"]
    bad_id = make_span(span_id="XYZ")
    self_parent = make_span(span_id=hex_id(5, 16), parent=hex_id(5, 16))
    result = platform.ingest.ingest_batch({"spans": [good, backwards, no_usage, bad_id, self_parent]})
    assert result.accepted == 1
    reasons = {r["index"]: " ".join(r["errors"]) for r in result.rejected}
    assert set(reasons) == {1, 2, 3, 4}
    assert "before start" in reasons[1]
    assert "gen_ai.usage.output_tokens" in reasons[2]
    assert "span_id" in reasons[3]
    assert "parent_span_id equals span_id" in reasons[4]
    assert platform.metrics.spans_rejected._value.get() == 4


def test_llm_span_without_required_genai_attributes_is_rejected(platform):
    span = make_span()
    del span["attributes"]["gen_ai.request.model"]
    result = platform.ingest.ingest_batch({"spans": [span]})
    assert result.accepted == 0 and "gen_ai.request.model" in result.rejected[0]["errors"][0]


def test_duplicates_are_counted_and_change_nothing(platform):
    span = make_span()
    first = platform.ingest.ingest_batch({"spans": [span, span]})
    second = platform.ingest.ingest_batch({"spans": [span]})
    assert (first.accepted, first.duplicates, second.accepted, second.duplicates) == (1, 1, 0, 1)
    assert len(platform.store.get_trace(span["trace_id"])) == 1


def test_unknown_model_cost_is_null_and_counted(platform):
    platform.ingest.ingest_batch({"spans": [make_span(model="mystery-llm")]})
    assert platform.store.get_trace("a" * 32)[0].cost_usd is None
    assert platform.metrics.unpriced.labels(model="other")._value.get() == 1  # labels: only priced models by name


def test_whole_batch_errors(platform):
    with pytest.raises(BadBatch):
        platform.ingest.ingest_batch({"items": []})
    with pytest.raises(BadBatch):
        platform.ingest.ingest_batch({"spans": [], "resource": {"service.name": ""}})
    with pytest.raises(BatchTooLarge):
        platform.ingest.ingest_batch({"spans": [{}] * 1001})


def test_outbox_event_matches_the_span_ingested_schema(platform):
    platform.bus.handlers.clear()
    platform.ingest.ingest_batch({"spans": [make_span()]})
    message = platform.bus.published["spans.v1"][0]
    schema("span.ingested.v1.schema.json").validate(message)
    assert message["cost_usd"] == pytest.approx(0.00045) and message["duration_ms"] == 100.0


def test_committed_sdk_fixture_is_valid_and_ingests_cleanly(platform, settings):
    from llmobs.fixtures import sdk_span_batch

    committed = json.loads((ROOT / "tests" / "fixtures" / "spans_from_python_sdk.json").read_text())
    assert committed == json.loads(json.dumps(sdk_span_batch(settings)))  # regenerate with make sdk-fixture
    schema("span.v1.schema.json").validate(committed)
    result = platform.ingest.ingest_batch(committed)
    assert result.accepted == len(committed["spans"]) == 5 and not result.rejected
    completion = next(s for s in committed["spans"] if s["kind"] == "llm")["attributes"]["gen_ai.completion"]
    assert "[REDACTED:EMAIL]" in completion and "@" not in completion


# ---------------------------------------------------------------- bus and relay


def test_in_process_bus_retries_then_dead_letters():
    bus = InProcessBus()
    calls = []

    def flaky(payload):
        calls.append(payload)
        raise RuntimeError("store down")

    bus.subscribe("spans.v1", flaky)
    bus.publish(OutboxEvent("spans.v1", "k", {"n": 1}))
    assert len(calls) == 3 and bus.dead_letters[0]["attempts"] == 3


def test_relay_keeps_rows_when_the_broker_does_not_acknowledge(platform):
    class Unacked:
        def __init__(self):
            self.sent = []

        def publish(self, event):
            self.sent.append(event.id)

        def flush(self, timeout=10.0):
            raise RuntimeError("1 message(s) not delivered")

    platform.store._append_outbox(OutboxEvent("spans.v1", "k", {}))
    relay = OutboxRelay(platform.store, Unacked())
    with pytest.raises(RuntimeError):
        relay.drain()
    assert platform.store.outbox_pending() == 1
    platform.store._append_outbox(OutboxEvent("spans.v1", "k2", {}))
    order = InProcessBus()
    seen = []
    order.subscribe("spans.v1", lambda p: seen.append(p))
    OutboxRelay(platform.store, order).drain()
    assert platform.store.outbox_pending() == 0 and len(seen) == 2


class FakeMessage:
    def __init__(self, value: bytes) -> None:
        self._value = value

    def error(self):
        return None

    def partition(self):
        return 2

    def value(self):
        return self._value

    def key(self):
        return b"trace"

    def headers(self):
        return [("schema-version", b"1")]

    def topic(self):
        return "llmobs-py.spans.v1"

    def offset(self):
        return 7


class FakeProducer:
    """A dead-letter producer; the first `undelivered` records time out instead of being acknowledged."""

    def __init__(self, undelivered: int = 0):
        self.produced = []
        self.undelivered = undelivered
        self._waiting = []

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        self._waiting.append(((topic, key, value, dict(headers)), on_delivery))

    def flush(self, timeout=None):
        waiting, self._waiting = self._waiting, []
        if self.undelivered:
            self.undelivered -= 1
            return len(waiting)
        for record, on_delivery in waiting:
            self.produced.append(record)
            if on_delivery is not None:
                on_delivery(None, None)
        return 0


class FakeKafkaConsumer:
    """The broker's side of the consumer: hands out the given messages, records commits and pauses."""

    def __init__(self, messages=()):
        self.messages, self.commits, self.paused = list(messages), [], 0

    def subscribe(self, topics, on_assign=None):
        pass

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None

    def commit(self, message, asynchronous):
        self.commits.append(message)

    def assignment(self):
        return ["p0"]

    def pause(self, partitions):
        self.paused += 1

    def resume(self, partitions):
        pass

    def close(self):
        pass


def consumer_with(handler, messages=(), undelivered: int = 0) -> OnlineEvalConsumer:
    consumer = OnlineEvalConsumer.__new__(OnlineEvalConsumer)  # no broker: test the processing logic only
    consumer.topics = {"spans.v1": "llmobs-py.spans.v1", "dlt": "llmobs-py.online-evals.dlt"}
    consumer.handler, consumer.backoff_s, consumer._sleep = handler, 0.1, lambda s: None
    consumer.dlt, consumer.dead_lettered, consumer.processed = FakeProducer(undelivered), 0, 0
    consumer.consumer, consumer._held = FakeKafkaConsumer(messages), deque()
    consumer._stop, consumer.schema = threading.Event(), None
    return consumer


def test_consumer_retries_then_succeeds():
    attempts = []

    def handler(payload):
        attempts.append(payload)
        if len(attempts) < 3:
            raise RuntimeError("db busy")

    consumer = consumer_with(handler)
    consumer._process(FakeMessage(b'{"span": {}}'))
    assert len(attempts) == 3 and consumer.dead_lettered == 0


def test_consumer_dead_letters_after_three_attempts_and_poison_at_once():
    consumer = consumer_with(lambda p: (_ for _ in ()).throw(RuntimeError("bad span")))
    consumer._process(FakeMessage(b'{"span": {}}'))
    topic, _, _, headers = consumer.dlt.produced[0]
    assert topic == "llmobs-py.online-evals.dlt"
    assert headers["attempts"] == b"3" and headers["original-topic"] == b"llmobs-py.spans.v1"
    assert b"bad span" in headers["error"]
    calls = []
    poison = consumer_with(lambda p: calls.append(p))
    poison._process(FakeMessage(b"not json"))
    assert calls == [] and poison.dead_lettered == 1
    headers = poison.dlt.produced[0][3]
    assert headers["attempts"] == b"1"  # it was read once, not tried three times
    assert (headers["original-partition"], headers["original-offset"]) == (b"2", b"7")


# ---------------------------------------------------------------- rate limiter


def test_memory_rate_limiter_per_key_and_window():
    now = [120.0]
    limiter = MemoryRateLimiter(2, clock=lambda: now[0])
    assert limiter.allow("k")[0] and limiter.allow("k")[0]
    allowed, retry = limiter.allow("k")
    assert not allowed and 1 <= retry <= 60
    assert limiter.allow("other")[0]
    now[0] = 181.0
    assert limiter.allow("k")[0]


# ---------------------------------------------------------------- alerts


def rule(**kw) -> AlertRule:
    base = dict(
        name="r", type="latency_p95", severity="warning", summary="s", for_s=120, window_s=300, threshold=1000.0, min_count=2
    )
    base.update(kw)
    return AlertRule(**base)


def ingest_llm(
    platform,
    n: int,
    start_min: float,
    duration_ms: float,
    status: str = "OK",
    route="support.answer",
    app="support-bot",
    completion="Fine.",
    first_id: int = 0,
    model="standin-pro",
):
    spans = [
        make_span(
            trace_id=hex_id(first_id + k + 1, 32),
            span_id=hex_id(first_id + k + 1, 16),
            start_ms=(start_min * 60_000) + k * 1000,
            duration_ms=duration_ms,
            status=status,
            route=route,
            app=app,
            completion=completion,
            model=model,
        )
        for k in range(n)
    ]
    platform.ingest.ingest_batch({"spans": spans})


def at(minute: float):
    return ns_to_dt(DAY_NS + int(minute * 60e9))


def engine(platform, *rules) -> AlertEngine:
    e = AlertEngine(AlertConfig(60, tuple(rules)), platform.store, platform.metrics)
    e.after_evaluate.append(platform.relay.drain)
    return e


def test_pending_then_firing_then_resolved(platform):
    ingest_llm(platform, 3, 0, 2000)
    e = engine(platform, rule())
    assert e.evaluate(at(1))["transitions"] == [{"rule": "r", "from": "inactive", "to": "pending", "value": 2000.0}]
    assert e.evaluate(at(2))["transitions"] == []
    assert e.evaluate(at(3))["transitions"][0]["to"] == "firing"
    firing = platform.store.list_alerts("firing")[0]
    assert firing.alert_id == alert_id("r", at(1)) and firing.fired_at == at(3)
    resolved = e.evaluate(at(10))["transitions"][0]
    assert resolved == {"rule": "r", "from": "firing", "to": "resolved", "value": None}
    published = platform.bus.published["alerts.v1"]
    assert [m["state"] for m in published] == ["firing", "resolved"]
    for m in published:
        schema("alert.v1.schema.json").validate(m)
    assert platform.metrics.alerts_firing.labels(rule="r")._value.get() == 0


def test_pending_that_clears_is_never_published(platform):
    ingest_llm(platform, 2, 0, 2000)
    e = engine(platform, rule(for_s=600))
    e.evaluate(at(1))
    assert e.evaluate(at(6))["transitions"] == [{"rule": "r", "from": "pending", "to": "inactive", "value": None}]
    assert platform.store.list_alerts() == [] and "alerts.v1" not in platform.bus.published


def test_min_requests_and_for_zero(platform):
    ingest_llm(platform, 1, 0, 5000)
    e = engine(platform, rule(for_s=0))
    assert e.evaluate(at(1))["transitions"] == []
    ingest_llm(platform, 1, 1.5, 5000, first_id=10)
    assert e.evaluate(at(2))["transitions"][0]["to"] == "firing"


def test_error_rate_daily_cost_and_pii(platform):
    ingest_llm(platform, 2, 0, 100, status="ERROR", app="inv", route="extract.invoice")
    ingest_llm(platform, 2, 0.2, 100, app="inv", route="extract.invoice", first_id=10)
    ingest_llm(platform, 1, 0.5, 100, completion="Call [REDACTED:PHONE]", first_id=20, route="extract.invoice", app="leaky")
    rules = [
        rule(name="err", type="error_rate", threshold=0.4, app="inv", for_s=0),
        rule(name="cost", type="daily_cost", threshold=0.0005, app="inv", window_s=None, for_s=0),
        rule(name="pii", type="pii_leak_count", threshold=0, for_s=0, min_count=1),
    ]
    result = {t["rule"]: t for t in engine(platform, *rules).evaluate(at(1))["transitions"]}
    assert result["err"]["value"] == 0.5
    assert result["cost"]["value"] == pytest.approx(0.0009)  # two OK calls at 0.00045, errors cost 0
    assert "pii" not in result  # the leak's pii_leak evaluator only counts SDK redactions


def test_pii_rule_fires_on_failed_pii_results(platform):
    span = make_span(route="extract.invoice", completion="Call [REDACTED:PHONE]", extra={"llmobs.redactions.completion": 1})
    platform.ingest.ingest_batch({"spans": [span]})
    t = engine(platform, rule(name="pii", type="pii_leak_count", threshold=0, for_s=0)).evaluate(at(1))
    assert t["transitions"][0]["value"] == 1.0


def test_eval_pass_rate_drop(platform):
    good = '{"invoice_number":"A","vendor":"V","total":1,"currency":"USD","due_date":"2027-01-01"}'
    ingest_llm(platform, 10, 0, 100, route="extract.invoice", completion=good)
    ingest_llm(platform, 10, 30, 100, route="extract.invoice", completion=good[:10], first_id=100)
    r = rule(
        name="drop",
        type="eval_pass_rate_drop",
        evaluator="json_schema",
        window_s=1200,
        baseline_window_s=3600,
        threshold=0.15,
        min_count=10,
        for_s=0,
    )
    t = engine(platform, r).evaluate(at(40))["transitions"][0]
    assert t["to"] == "firing" and t["value"] == 1.0


def test_one_of_two_engines_publishes_a_transition(platform):
    ingest_llm(platform, 3, 0, 2000)
    a, b = engine(platform, rule(for_s=0)), engine(platform, rule(for_s=0))
    assert a.evaluate(at(1))["transitions"]
    # the second engine sees the stored firing alert and stays quiet
    assert b.evaluate(at(1))["transitions"] == []
    assert len(platform.bus.published["alerts.v1"]) == 1


def test_a_transition_another_engine_made_first_is_not_repeated(platform):
    """Both engines read the pending alert; the slower one must neither publish nor report it."""
    ingest_llm(platform, 3, 0, 2000)
    slow, fast = engine(platform, rule(for_s=60)), engine(platform, rule(for_s=60))
    slow.evaluate(at(1))
    read = platform.store.open_alert
    stale = read("r")
    fast.evaluate(at(2))
    platform.store.open_alert = lambda name: stale
    assert slow.evaluate(at(2))["transitions"] == []
    platform.store.open_alert = read
    assert [m["state"] for m in platform.bus.published["alerts.v1"]] == ["firing"]
    assert platform.store.open_alert("r").state == "firing"


def test_alert_ids_are_stable(platform):
    assert alert_id("pii-leak", at(0) + timedelta(hours=11, minutes=16)) == alert_id(
        "pii-leak", ns_to_dt(DAY_NS + (11 * 60 + 16) * 60 * 10**9)
    )
