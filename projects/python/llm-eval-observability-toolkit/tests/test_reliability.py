# The collector under bad input and failing services: spans the store cannot take, broken parent ids,
# large bodies, an unreachable or hanging Redis, a database that is away, alert writes that fail, and
# events or messages that can never be delivered. What must hold: good spans are stored, nothing is
# published twice or lost silently, and the API keeps answering.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
from dataclasses import replace
from datetime import UTC, datetime

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient

from llmobs.api import create_app
from llmobs.bus import OutboxRelay
from llmobs.metrics import Metrics
from llmobs.platform import Platform
from llmobs.store.base import OutboxEvent
from tests.conftest import DAY_NS, ROOT, hex_id, make_span
from tests.test_collector import FakeMessage, at, consumer_with, engine, ingest_llm, rule


def spans(n: int, first: int = 1, **kw) -> list[dict]:
    return [make_span(hex_id(first + i, 32), hex_id(first + i, 16), start_ms=i * 1000, **kw) for i in range(n)]


def value(metric, **labels) -> float:
    return (metric.labels(**labels) if labels else metric)._value.get()


# ---------------------------------------------------------------- one bad span costs one span

BAD_SPANS = {
    "a NUL character": lambda s: s["attributes"].update({"gen_ai.completion": "a\x00b"}),
    "a NUL character in a key": lambda s: s["attributes"].update({"a\x00": "b"}),
    "half a surrogate pair": lambda s: s["attributes"].update({"gen_ai.prompt": "\ud83d"}),
    "NaN": lambda s: s["attributes"].update({"score": float("nan")}),
    "an id with a newline": lambda s: s.update({"span_id": s["span_id"] + "\n"}),
    "too many tokens": lambda s: s["attributes"].update({"gen_ai.usage.input_tokens": 3_000_000_000}),
    "a time past 2^63": lambda s: s.update({"end_time_unix_nano": 2**63}),
    "a long completion": lambda s: s["attributes"].update({"gen_ai.completion": "x" * 200_001}),
    "a long route": lambda s: s["attributes"].update({"app.route": "r" * 5000}),
    "more than 900,000 bytes": lambda s: s["attributes"].update({"llmobs.retrieval.documents": ["é" * 8192] * 60}),
    "deep nesting": lambda s: s["attributes"].update({"x": json.loads("[" * 900 + "]" * 900)}),
}


@pytest.mark.parametrize("bad", BAD_SPANS)
def test_a_span_that_cannot_be_stored_is_refused_alone(client, bad):
    batch = spans(4)
    BAD_SPANS[bad](batch[1])
    response = client.post("/v1/traces", content=json.dumps({"spans": batch}))
    assert response.status_code == 200
    body = response.json()
    assert body["accepted"] == 3
    assert [r["index"] for r in body["rejected"]] == [1] and body["rejected"][0]["errors"]


def test_the_response_model_is_priced_first_then_the_requested_one(platform):
    dated = {"gen_ai.response.model": "gpt-4o-mini-2024-07-18"}
    both_unknown = make_span(hex_id(2, 32), hex_id(2, 16), model="mystery", extra={"gen_ai.response.model": "odd"})
    platform.ingest.ingest_batch({"spans": [make_span(model="gpt-4o-mini", extra=dated), both_unknown]})
    platform.ingest.ingest_batch({"spans": [both_unknown] * 2})  # sent again: still one span without a price
    assert platform.store.get_trace("a" * 32)[0].cost_usd == platform.shared.prices.cost("gpt-4o-mini", 100, 20)
    assert platform.store.get_trace(hex_id(2, 32))[0].cost_usd is None
    assert value(platform.metrics.unpriced, model="other") == 1


def test_a_redelivered_message_counts_no_result_twice(platform):
    from llmobs.collector import span_ingested_message

    platform.ingest.ingest_batch({"spans": [make_span(route="extract.invoice", completion="{}")]})
    counted = value(platform.metrics.eval_results, evaluator="pii_leak", result="pass")
    platform.online.handle(span_ingested_message(platform.store.get_trace("a" * 32)[0]))
    assert counted == value(platform.metrics.eval_results, evaluator="pii_leak", result="pass") == 1


def test_metric_labels_stay_few():
    metrics = Metrics(routes=["r"], models=["m"], max_apps=2)
    assert [metrics.route_label(x) for x in ("r", "user-17", None)] == ["r", "other", ""]
    assert [metrics.model_label(x) for x in ("m", "x")] == ["m", "other"]
    assert [metrics.app_label(x) for x in ("a", "b", "c", "a")] == ["a", "b", "other", "a"]


def test_many_routes_from_a_client_add_no_series(client):
    batch = spans(300)
    for i, span in enumerate(batch):
        span["attributes"]["app.route"] = f"route-{i}"
    client.post("/v1/traces", json={"spans": batch})
    text = client.get("/metrics").text
    assert text.count("llmobs_spans_ingested_total{") == 1 and 'route="other"' in text


# ---------------------------------------------------------------- traces with broken parents


def test_a_cycle_of_parents_breaks_neither_the_list_nor_the_trace(client):
    a, b = hex_id(1, 16), hex_id(2, 16)
    cycle = [make_span("c" * 32, a, parent=b), make_span("c" * 32, b, parent=a, start_ms=5, kind="tool")]
    client.post("/v1/traces", json={"spans": cycle + [make_span()]})
    listed = {t["trace_id"]: t for t in client.get("/v1/traces").json()["traces"]}
    assert set(listed) == {"a" * 32, "c" * 32} and listed["c" * 32]["root_span_id"] is None
    detail = client.get("/v1/traces/" + "c" * 32).json()["spans"]
    assert [(s["span_id"], s["depth"]) for s in detail] == [(a, 0), (b, 1)]


def test_a_cycle_beside_a_root_is_listed_as_an_extra_root(client):
    tid = "d" * 32
    a, b = hex_id(1, 16), hex_id(2, 16)
    batch = [make_span(tid, hex_id(9, 16)), make_span(tid, a, parent=b, start_ms=2), make_span(tid, b, parent=a, start_ms=1)]
    client.post("/v1/traces", json={"spans": batch})
    detail = client.get(f"/v1/traces/{tid}").json()["spans"]
    assert [(s["span_id"], s["depth"]) for s in detail] == [(hex_id(9, 16), 0), (b, 0), (a, 1)]


def test_a_chain_of_two_thousand_spans_is_shown(client):
    tid = "e" * 32
    chain = [make_span(tid, hex_id(i + 1, 16), parent=hex_id(i, 16) if i else None, kind="tool") for i in range(2000)]
    for part in (chain[:1000], chain[1000:]):
        assert client.post("/v1/traces", json={"spans": part}).json()["accepted"] == 1000
    detail = client.get(f"/v1/traces/{tid}")
    assert detail.status_code == 200 and detail.json()["spans"][-1]["depth"] == 1999


# ---------------------------------------------------------------- requests


def test_a_body_over_the_limit_is_refused_while_it_is_read(settings, shared):
    keyed = replace(settings, max_body_bytes=1000, api_keys=frozenset({"k"}))
    read: list[int] = []

    def chunks():
        for _ in range(100):
            read.append(1)
            yield b" " * 500

    with TestClient(create_app(Platform.build(keyed, shared=shared))) as c:
        for path in ("/v1/traces", "/v1/offline/runs"):
            assert c.post(path, content=chunks()).status_code == 401  # the key first, whatever the size
            assert c.post(path, content=chunks(), headers={"X-API-Key": "k"}).status_code == 413
            assert c.post(path, content=b" " * 1001, headers={"X-API-Key": "k"}).status_code == 413


def test_without_keys_all_callers_share_one_rate_limit(settings, shared):
    with TestClient(create_app(Platform.build(replace(settings, ingest_rate_per_min=1), shared=shared))) as c:
        codes = [c.post("/v1/traces", json={"spans": []}, headers={"X-API-Key": f"k{i}"}).status_code for i in range(3)]
    assert codes == [200, 429, 429]


def test_a_key_with_other_characters_is_unknown_not_an_error(settings, shared):
    with TestClient(create_app(Platform.build(replace(settings, api_keys=frozenset({"k"})), shared=shared))) as c:
        assert c.post("/v1/traces", json={"spans": []}, headers={"X-API-Key": "é".encode()}).status_code == 401


def test_empty_parameters_mean_no_filter(client):
    client.post("/v1/traces", json={"spans": spans(2)})
    everything = client.get("/v1/traces").json()
    empty = client.get("/v1/traces?route=&app=&model=&status=&min_latency_ms=&limit=")
    assert empty.status_code == 200 and empty.json() == everything and len(everything["traces"]) == 2
    assert client.get("/v1/alerts?state=&rule=").status_code == 200
    assert client.get("/v1/metrics/summary?window=&group_by=&end=").json()["window"] == "1h"


def test_odd_parameters_are_refused_not_an_error(client):
    assert client.get("/v1/metrics/summary?window=1d&end=0001-01-01T00:00:00Z").status_code == 400
    assert client.get("/v1/traces?route=a%00b").status_code == 400
    assert client.get("/v1/traces/a%00b").status_code == 400
    assert client.get("/v1/traces?min_latency_ms=nan").status_code == 422
    assert client.post("/v1/traces", content="[" * 200_000).status_code == 400


def test_a_report_that_cannot_be_stored_is_refused(client):
    report = {"run_id": "r", "dataset": "d", "variant": "v", "model": "m", "created_at": "2026-12-01T00:00:00Z"}
    report |= {"summary": {}, "items": []}
    bad = ({"created_at": "yesterday"}, {"created_at": 5}, {"run_id": ["r"]}, {"run_id": "r" * 5000}, {"model": "\x00"})
    bad += ({"summary": "x"}, {"items": {}})
    for change in bad:
        assert client.post("/v1/offline/runs", content=json.dumps(report | change)).status_code == 400
    assert client.post("/v1/offline/runs", json=report).status_code == 201
    assert client.get("/v1/offline/compare?baseline=r&candidate=r").status_code == 422  # nothing to compare


def test_the_default_window_ignores_a_clock_far_ahead_and_offline_runs(platform):
    from llmobs.aggregation import metrics_summary

    offline = make_span(hex_id(8, 32), hex_id(8, 16), start_ms=3_000, app="offline-eval")
    ahead = make_span(hex_id(9, 32), hex_id(9, 16), start_ms=3 * 3600_000)
    platform.ingest.ingest_batch({"spans": [*spans(2), offline, ahead]})
    now = datetime(2026, 12, 1, 0, 5, tzinfo=UTC)
    summary = metrics_summary(platform.store, "1h", "route", now=now)
    assert summary["end"] == "2026-12-01T00:00:01.100Z" and summary["groups"][0]["requests"] == 2
    empty = metrics_summary(platform.store, "1h", "route", now=datetime(2026, 11, 1, tzinfo=UTC))
    assert empty["end"] == "2026-11-01T00:00:00.000Z" and empty["groups"] == []


# ---------------------------------------------------------------- services that are away


def test_readiness_does_not_depend_on_redis(settings, shared):
    platform = Platform.build(replace(settings, redis_url="redis://127.0.0.1:1/0"), shared=shared)
    with TestClient(create_app(platform)) as c:
        ready = c.get("/readyz")
        assert ready.status_code == 200 and ready.json()["checks"]["redis"] is False
        assert c.post("/v1/traces", json={"spans": spans(1)}).json()["accepted"] == 1


def test_metrics_are_served_while_the_store_is_down(client, platform, monkeypatch):
    def down():
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(platform.store, "outbox_pending", down)
    assert client.get("/metrics").status_code == 200
    monkeypatch.setattr(platform.store, "ping", lambda: False)
    ready = client.get("/readyz")
    assert ready.status_code == 503 and ready.json()["checks"] == {"store": False, "outbox_pending": None}


def test_a_hanging_redis_does_not_hold_up_the_api(settings, shared):
    with socket.create_server(("127.0.0.1", 0)) as silent:  # accepts connections and never answers
        url = f"redis://127.0.0.1:{silent.getsockname()[1]}/0"
        app = create_app(Platform.build(replace(settings, redis_url=url), shared=shared))

        async def run() -> tuple[float, list[int]]:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://t") as c:
                posts = [asyncio.create_task(c.post("/v1/traces", json={"spans": []})) for _ in range(4)]
                started = time.perf_counter()
                await asyncio.sleep(0.05)  # a blocked event loop would stretch this too
                await c.get("/healthz")
                waited = time.perf_counter() - started
                return waited, [(await p).status_code for p in posts]

        waited, codes = asyncio.run(run())
    assert waited < 1.0 and codes == [200] * 4


def test_liveness_answers_while_every_worker_thread_waits_for_the_store(platform, monkeypatch):
    """A database that hangs fills the thread pool; Kubernetes must not restart the API for it."""
    import anyio.to_thread

    release = threading.Event()
    monkeypatch.setattr(platform.store, "list_runs", lambda: release.wait(10) and [])
    app = create_app(platform)

    async def run() -> bool:
        workers = int(anyio.to_thread.current_default_thread_limiter().total_tokens)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://t") as c:
            stuck = [asyncio.create_task(c.get("/v1/offline/runs")) for _ in range(workers + 5)]
            await asyncio.sleep(0.5)
            try:
                return (await asyncio.wait_for(c.get("/healthz"), 2)).status_code == 200
            except TimeoutError:
                return False
            finally:
                release.set()
                await asyncio.gather(*stuck)

    assert asyncio.run(run())


def test_redis_is_left_alone_for_a_while_after_a_failure():
    from llmobs.redis_support import RedisGate, RedisRateLimiter

    now, calls = [0.0], []

    class Down:
        def pipeline(self):
            calls.append(1)
            raise ConnectionError("down")

    limiter = RedisRateLimiter(RedisGate(Down(), pause_s=5, clock=lambda: now[0]), "p:", 1)
    assert [limiter.allow("k") for _ in range(3)] == [(True, 0)] * 3 and len(calls) == 1
    now[0] = 6.0
    limiter.allow("k")
    assert len(calls) == 2


# ---------------------------------------------------------------- alerts


def test_a_failed_alert_write_is_tried_again_and_published_once(platform):
    ingest_llm(platform, 3, 0, 2000)
    e = engine(platform, rule(for_s=60))
    e.evaluate(at(1))
    write, failures = platform.store.transition_alert, [1]

    def flaky(*args):
        if failures:
            failures.pop()
            raise psycopg.OperationalError("connection lost")
        return write(*args)

    platform.store.transition_alert = flaky
    assert e.evaluate(at(2))["transitions"] == [] and platform.store.open_alert("r").state == "pending"
    assert e.evaluate(at(3))["transitions"][0]["to"] == "firing"
    assert [m["state"] for m in platform.bus.published["alerts.v1"]] == ["firing"]


def test_every_replica_shows_the_firing_alert_and_its_end(platform):
    ingest_llm(platform, 3, 0, 2000)
    a, b = engine(platform, rule(for_s=0)), engine(platform, rule(for_s=0))
    b.metrics = Metrics()

    def gauges() -> list[float]:
        return [value(e.metrics.alerts_firing, rule="r") for e in (a, b)]

    a.evaluate(at(1))
    b.evaluate(at(1))
    assert gauges() == [1, 1]
    b.evaluate(at(20))
    a.evaluate(at(20))
    assert gauges() == [0, 0]


def test_a_measurement_older_than_the_other_engines_transition_opens_no_second_alert(platform):
    ingest_llm(platform, 3, 0, 2000)
    slow, other = engine(platform, rule(for_s=0)), engine(platform, rule(for_s=0))
    slow.evaluate(at(1))
    measure = slow.measure

    def measured_just_before_the_other_engine_resolved(r, t):
        m = measure(r, t)
        other.evaluate(at(20))
        return m

    slow.measure = measured_just_before_the_other_engine_resolved
    assert slow.evaluate(at(2))["transitions"] == []
    assert [a.state for a in platform.store.list_alerts()] == ["resolved"]


def test_offline_runs_do_not_fire_live_alerts(platform):
    ingest_llm(platform, 3, 0, 9000, app="offline-eval")
    assert engine(platform, rule(for_s=0)).evaluate(at(1))["transitions"] == []
    assert engine(platform, rule(for_s=0, app="offline-eval")).evaluate(at(1))["transitions"]  # unless asked for


# ---------------------------------------------------------------- outbox and consumer


class Refusing:
    """A publisher whose broker never takes event 1 (too large) and does not acknowledge event 3."""

    def __init__(self) -> None:
        self.sent: list[int] = []
        self.away = {3}

    def publish(self, event: OutboxEvent) -> None:
        from llmobs.bus import MessageRefused

        if event.id == 1:
            raise MessageRefused("message too large")
        self.sent.append(event.id)

    def flush(self, timeout: float = 10.0) -> None:
        from llmobs.bus import DeliveryError

        if self.away:
            raise DeliveryError({i: "timed out" for i in self.away}, {})


def test_a_refused_event_does_not_stop_the_outbox_and_the_order_is_kept(platform):
    for key in ("big", "a", "b", "b"):
        platform.store._append_outbox(OutboxEvent("alerts.v1", key, {}))
    publisher = Refusing()
    relay = OutboxRelay(platform.store, publisher, platform.metrics)
    with pytest.raises(RuntimeError):
        relay.drain()
    # 1 is out of the queue and counted, 2 is done, and 4 waits behind the unacknowledged 3 of its key.
    assert value(platform.metrics.outbox_failed) == 1
    assert [e.id for e in platform.store.outbox_batch()] == [3, 4]
    publisher.away = set()
    relay.drain()
    assert publisher.sent == [2, 3, 4, 3, 4] and platform.store.outbox_pending() == 0


def test_a_database_outage_is_waited_out_without_a_dead_letter():
    failures = [psycopg.OperationalError("connection refused")] * 5
    done = []

    def handler(payload):
        if failures:
            raise failures.pop()
        done.append(payload)

    consumer = consumer_with(handler, [FakeMessage(b'{"n": 1}')])
    consumer.run(max_messages=1)
    assert done == [{"n": 1}] and consumer.dead_lettered == 0 and consumer.dlt.produced == []
    assert consumer.consumer.paused >= 5  # paused and polled, so the group membership is kept
    assert len(consumer.consumer.commits) == 1


def test_a_stop_during_an_outage_leaves_the_message_uncommitted():
    def handler(payload):
        consumer.stop()
        raise psycopg.OperationalError("connection refused")

    consumer = consumer_with(handler, [FakeMessage(b"{}")])
    consumer.run()
    assert consumer.consumer.commits == [] and consumer.dead_lettered == 0


def test_a_database_that_only_reads_during_a_failover_is_an_outage(platform):
    failures = [psycopg.errors.ReadOnlySqlTransaction("cannot execute INSERT in a read-only transaction")] * 4

    def handler(payload):
        if failures:
            raise failures.pop()

    consumer = consumer_with(handler, [FakeMessage(b"{}")])
    consumer.run(max_messages=1)
    assert consumer.dead_lettered == 0 and not failures and len(consumer.consumer.commits) == 1


def test_a_dead_letter_that_is_not_delivered_is_tried_again_before_the_commit():
    consumer = consumer_with(lambda p: None, [FakeMessage(b"not json")], undelivered=2)
    consumer.run(max_messages=1)
    assert consumer.dead_lettered == 1 and len(consumer.dlt.produced) == 1
    assert len(consumer.consumer.commits) == 1 and consumer.dlt.undelivered == 0
    stuck = consumer_with(lambda p: None, [FakeMessage(b"not json")], undelivered=10**6)
    stuck._wait = lambda seconds: False  # stopped while the dead-letter topic is away
    stuck.run()
    assert stuck.consumer.commits == [] and stuck.dead_lettered == 0


def test_a_message_that_breaks_its_schema_is_dead_lettered_at_once():
    from jsonschema import Draft202012Validator

    calls = []
    consumer = consumer_with(calls.append)
    consumer.schema = Draft202012Validator(json.loads((ROOT / "schemas" / "span.ingested.v1.schema.json").read_text()))
    assert consumer._process(FakeMessage(b'{"span": {}}')) is True
    assert calls == [] and consumer.dlt.produced[0][3]["attempts"] == b"1"


def test_messages_are_checked_before_they_reach_the_outbox(platform):
    """Every message has to match its schema; a span whose message does not is refused with the reason."""
    import llmobs.collector as collector

    ingest_llm(platform, 3, 0, 2000)
    original = collector.span_ingested_message
    collector.span_ingested_message = lambda row: original(row) | {"schema_version": 2}
    try:
        result = platform.ingest.ingest_batch({"spans": [make_span()]})
    finally:
        collector.span_ingested_message = original
    assert result.accepted == 0 and "span.ingested message" in result.rejected[0]["errors"][0]


def test_the_in_process_bus_keeps_the_event_while_the_store_is_away(platform):
    handle, failures = platform.online.handle, [psycopg.OperationalError("away")]

    def flaky(message):
        if failures:
            raise failures.pop()
        return handle(message)

    platform.bus.handlers["spans.v1"] = [flaky]
    span = make_span(route="extract.invoice", completion="{}")
    assert platform.ingest.ingest_batch({"spans": [span]}).accepted == 1  # stored: the client must not resend
    assert platform.store.outbox_pending() == 1 and platform.bus.dead_letters == []
    platform.relay.drain()
    assert len(platform.store.evals(DAY_NS, DAY_NS + 10**12)) == 3
