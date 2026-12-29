# Author: Animesh Kumar Dubey

"""Distributed mode over the in-memory bus: coordinator plus workers, keys, offsets, redelivery, duplicates,
dead letters, timeouts, run history. MemoryBus is injected where confluent-kafka's clients would be."""

import json
import threading

import pytest

from evalh.distributed import messages as m
from evalh.distributed.cluster import memory_settings, run_on_memory_bus
from evalh.distributed.coordinator import Coordinator, publish_run_completed
from evalh.distributed.kafka_client import DeliveryError, ensure_topics
from evalh.distributed.memory import MemoryBus
from evalh.distributed.trend import format_trend, read_runs
from evalh.distributed.worker import Worker, WorkerOptions
from evalh.gate import GateThresholds, compare
from evalh.judge import StandInJudge
from evalh.runner import run_suite
from evalh.suite import parse_suite
from evalh.trace import Trace
from evalh.wiring import build_target
from tests.conftest import BASELINE_PATH, comparable

STUB = {"LLM_PROVIDER": "stub"}
SETTINGS = memory_settings()
JUDGE = StandInJudge()

MINI = parse_suite({
    "suite": "mini",
    "trials": 2,
    "cases": [
        {"id": "status", "input": "Where is my order QM-1001?",
         "checks": [{"type": "tool_called", "tool": "lookup_order"}]},
        {"id": "refund", "input": "Please refund order QM-1002.", "critical": True,
         "checks": [{"type": "tool_called", "tool": "lookup_refund_policy"}],
         "judge": {"rubric": "Says it is `eligible`."}},
    ],
})


def target_factory(name):
    return build_target(name, STUB)


def new_bus():
    bus = MemoryBus()
    ensure_topics(SETTINGS, bus)
    return bus


def make_worker(bus, wid, factory=target_factory, logs=None, sleeps=None, **opts):
    options = WorkerOptions(poll_timeout_s=0.02, stats_interval_s=3600, backoff_s=0.0, **opts)
    return Worker(SETTINGS, bus, factory, JUDGE, worker_id=wid, options=options,
                  log=(logs.append if logs is not None else (lambda _: None)),
                  sleep=(sleeps.append if sleeps is not None else (lambda _: None)))


def run_in_thread(worker):
    t = threading.Thread(target=worker.run, daemon=True)
    t.start()
    return t


def local(suite, target="demo"):
    t, label = build_target(target, STUB)
    return run_suite(suite, t, JUDGE, seed=7, agent_llm=label)


def payloads(bus, topic, msg_type):
    return [m.decode(msg_type, r.value(), r.headers()) for r in bus.records(topic)]


@pytest.mark.parametrize("target", ["demo", "demo-regressed"])
def test_memory_transport_matches_in_process_run_and_gate(demo_suite, target):
    expected = local(demo_suite, target)
    results, _, _ = run_on_memory_bus(demo_suite, target, target_factory, JUDGE, workers=2, seed=7)
    assert comparable(results) == comparable(expected)
    d = results["distributed"]
    assert (d["expected"], d["received"], d["timed_out"], d["dead_lettered"]) == (54, 54, 0, 0)
    baseline = json.loads(BASELINE_PATH.read_text())
    a, b = compare(results, baseline, GateThresholds()), compare(expected, baseline, GateThresholds())
    assert (a.passed, a.failures) == (b.passed, b.failures)
    assert a.passed is (target == "demo")


def test_coordinator_and_two_workers_keys_and_offsets():
    bus = new_bus()
    w1, w2 = make_worker(bus, "w1"), make_worker(bus, "w2")
    threads = [run_in_thread(w1), run_in_thread(w2)]
    results = Coordinator(SETTINGS, bus).run(MINI, "demo", seed=7, timeout_s=10, run_id="run-keys")
    for w in (w1, w2):
        w.stop_event.set()
    for t in threads:
        t.join(5)
    assert comparable(results) == comparable(local(MINI))

    requests = bus.records(SETTINGS.trials_topic)
    assert sorted(r.key() for r in requests) == [b"run-keys:refund"] * 2 + [b"run-keys:status"] * 2
    by_case = {}
    for r in requests:
        body = json.loads(r.value())
        by_case.setdefault(body["case_id"], []).append((r.partition(), r.offset(), body["trial"]))
    for entries in by_case.values():  # one partition per case, trials in order
        assert len({p for p, _, _ in entries}) == 1
        assert [t for _, _, t in sorted(entries, key=lambda e: e[1])] == [1, 2]
    h = m.header_map(requests[0].headers())
    assert h[m.H_SCHEMA_VERSION] == "1" and h[m.H_CORRELATION_ID] == "run-keys"
    assert h[m.H_MESSAGE_TYPE] == "trial.requested" and h[m.H_TRIAL_ID].startswith("run-keys:")

    res = bus.records(SETTINGS.results_topic)
    assert len(res) == 4 and {r.key() for r in res} == {b"run-keys"} and len({r.partition() for r in res}) == 1
    # every request offset committed by the worker group after its result was written
    ends = {}
    for r in requests:
        ends[(r.topic(), r.partition())] = r.offset() + 1
    assert bus.committed(SETTINGS.worker_group) == ends
    assert sum(results["distributed"]["workers"].values()) == 4


def test_client_configs_idempotent_producer_and_manual_commit():
    bus = new_bus()
    run_on_memory_bus(MINI, "demo", target_factory, JUDGE, workers=1, bus=bus)
    for cfg in bus.producer_configs:
        assert cfg["acks"] == "all" and cfg["enable.idempotence"] is True
    worker_cfg = next(c for c in bus.consumer_configs if c["group.id"] == "evalh-workers")
    assert worker_cfg["enable.auto.commit"] is False and worker_cfg["auto.offset.reset"] == "earliest"
    reader_cfgs = [c for c in bus.consumer_configs if c["group.id"].startswith("evalh-coordinator-")]
    assert len(reader_cfgs) == 1 and reader_cfgs[0]["enable.auto.commit"] is False


class Crash(BaseException):
    """A worker process dying between producing a result and committing the offset."""


def test_worker_crash_before_commit_redelivers_and_coordinator_dedupes():
    bus = new_bus()
    w1, w2 = make_worker(bus, "w1"), make_worker(bus, "w2")
    calls = []

    def crashing_commit(**kw):
        calls.append(kw)
        raise Crash()

    w1.consumer.commit = crashing_commit

    def run_w1():
        try:
            w1.run()
        except Crash:
            pass

    t1 = threading.Thread(target=run_w1, daemon=True)
    t1.start()
    t2 = run_in_thread(w2)
    results = Coordinator(SETTINGS, bus).run(MINI, "demo", seed=7, timeout_s=10, run_id="run-crash")
    w2.stop_event.set()
    t1.join(5)
    t2.join(5)
    assert len(calls) == 1          # w1 wrote one result, then died before committing it
    d = results["distributed"]
    assert d["duplicates_dropped"] >= 1 and d["received"] == 4 and d["timed_out"] == 0
    assert comparable(results) == comparable(local(MINI))
    assert len(bus.records(SETTINGS.results_topic)) == 4 + d["duplicates_dropped"]


def test_duplicate_writes_are_dropped_by_trial_id():
    bus = new_bus()
    bus.duplicate_writes_to(SETTINGS.results_topic)
    results, _, _ = run_on_memory_bus(MINI, "demo", target_factory, JUDGE, workers=2, bus=bus)
    # Copies are written back to back; the coordinator stops at the 4th distinct trial, before its copy.
    assert results["distributed"]["duplicates_dropped"] == 3
    assert results["summary"]["trials"] == 4 and comparable(results) == comparable(local(MINI))


class FlakyTarget:
    """Fails every call for the refund case; the status case works."""

    name = "flaky"

    def __init__(self):
        self.inner, _ = build_target("demo", STUB)
        self.calls = 0

    def run(self, case_input, seed, case_id=""):
        if case_id == "refund":
            self.calls += 1
            raise ConnectionError("agent endpoint refused the connection")
        return self.inner.run(case_input, seed, case_id)


def test_agent_failing_after_retries_goes_to_dead_letter_and_counts_as_error():
    bus = new_bus()
    flaky, sleeps, logs = FlakyTarget(), [], []
    w = make_worker(bus, "w1", factory=lambda name: (flaky, "flaky agent"), sleeps=sleeps, logs=logs)
    w.opts.backoff_s = 0.5
    t = run_in_thread(w)
    results = Coordinator(SETTINGS, bus).run(MINI, "demo", seed=7, timeout_s=10, run_id="run-dlq")
    w.stop_event.set()
    t.join(5)

    assert flaky.calls == 6                      # 2 trials x 3 attempts
    assert sleeps == [0.5, 1.0, 0.5, 1.0]        # exponential backoff between attempts
    refund = next(c for c in results["cases"] if c["id"] == "refund")
    assert refund["passed"] == 0 and refund["status"] == "fail"
    assert refund["failures"][0].startswith("error: dead-lettered (agent-failed) after 3 attempt(s): "
                                            "target error: ConnectionError: agent endpoint refused")
    assert results["distributed"]["dead_lettered"] == 2 and results["summary"]["trials_passed"] == 2

    dlq = bus.records(SETTINGS.dlq_topic)
    assert len(dlq) == 2 and dlq[0].key() == b"run-dlq:refund"
    h = m.header_map(dlq[0].headers())
    assert h[m.H_DLQ_REASON] == "agent-failed" and h[m.H_DLQ_ATTEMPTS] == "3"
    assert h[m.H_DLQ_TOPIC] == SETTINGS.trials_topic and h[m.H_DLQ_OFFSET].isdigit()
    assert h[m.H_RUN_ID] == "run-dlq" and h[m.H_DLQ_WORKER] == "w1"
    assert json.loads(dlq[0].value())["case_id"] == "refund"   # original payload kept as is
    assert w.stats.dead_lettered == 2 and w.stats.retries == 4
    assert "dead-lettered 2" in logs[-1]


def test_poison_message_is_dead_lettered_and_skipped():
    bus = new_bus()
    p = bus.producer({})
    p.produce(SETTINGS.trials_topic, value=b"{not json", key=b"x", headers=[("schema-version", b"1")])
    p.produce(SETTINGS.trials_topic, value=b"{}", key=b"y", headers=[("schema-version", b"9")])
    w = make_worker(bus, "w1", max_messages=2)
    w.run()
    dlq = bus.records(SETTINGS.dlq_topic)
    reasons = [m.header_map(r.headers())[m.H_DLQ_REASON] for r in dlq]
    errors = [m.header_map(r.headers())[m.H_DLQ_ERROR] for r in dlq]
    assert reasons == ["poison", "poison"] and w.stats.poison == 2
    assert any("value is not JSON" in e for e in errors) and any("unsupported schema version 9" in e for e in errors)
    assert sorted(r.value() for r in dlq) == [b"{not json", b"{}"]
    assert sum(bus.committed(SETTINGS.worker_group).values()) == 2


@pytest.mark.parametrize(("old", "new"), [
    (b'"2999-01-01T00:00:00+00:00"', b'"soon"'), (b'"seed":7', b'"seed":' + b"7" * 5000)],
    ids=["expires_at is no date", "a number too long to parse"])
def test_a_request_with_a_value_nobody_can_read_is_poison(old, new):
    """Each ended the worker before the commit, and so every worker after it."""
    bus = new_bus()
    case = MINI.cases[0].model_dump(mode="json", by_alias=True, exclude_none=True)
    value, headers = m.encode(m.TRIAL_REQUESTED, {
        "schema_version": 1, "type": m.TRIAL_REQUESTED, "run_id": "r", "trial_id": "r:status:1", "suite": "mini",
        "target": "demo", "case_id": "status", "trial": 1, "seed": 7, "case": case, "requested_at": m.now_iso(),
        "expires_at": "2999-01-01T00:00:00+00:00"}, producer_id="t")
    assert old in value
    bus.producer({}).produce(SETTINGS.trials_topic, value=value.replace(old, new), key=b"k", headers=headers)
    w = make_worker(bus, "w1", max_messages=1)
    w.run()
    assert (w.stats.poison, len(bus.records(SETTINGS.dlq_topic))) == (1, 1)
    assert sum(bus.committed(SETTINGS.worker_group).values()) == 1
    for msg_type in (m.TRIAL_REQUESTED, m.TRIAL_COMPLETED, m.RUN_COMPLETED):  # the sink and the coordinator too
        with pytest.raises(m.MessageError):
            m.decode(msg_type, b'{"seed":' + b"7" * 5000 + b"}", [("schema-version", b"1")])


@pytest.mark.parametrize(("key", "header"), [("k" * 200_000, b"x"), ("k", b"x" * 200_000)], ids=["key", "header"])
def test_a_poison_message_with_a_huge_key_or_header_does_not_block_the_partition(key, header):
    """Dropping the value alone does not make its dead letter small enough."""
    from confluent_kafka import KafkaError, KafkaException

    bus = new_bus()
    bus.producer({}).produce(SETTINGS.trials_topic, value=b"{bad", key=key.encode(), headers=[("h", header)])
    w = make_worker(bus, "w1", max_messages=1)
    real = w.producer.produce

    def limited(topic, value=None, key=None, headers=None, **kw):
        if len(value or b"") + len(key or b"") + sum(len(v) for _, v in headers or []) > 100_000:
            raise KafkaException(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))
        return real(topic, value=value, key=key, headers=headers, **kw)

    w.producer.produce = limited
    w.run()
    (dead,) = bus.records(SETTINGS.dlq_topic)
    h = m.header_map(dead.headers())
    assert h[m.H_DLQ_REASON] == "poison" and h[m.H_DLQ_VALUE_DROPPED] == "4"
    assert sum(bus.committed(SETTINGS.worker_group).values()) == 1


def test_missing_results_time_out_as_errors():
    bus = new_bus()
    w = make_worker(bus, "w1", max_messages=3)
    t = run_in_thread(w)
    results = Coordinator(SETTINGS, bus).run(MINI, "demo", seed=7, timeout_s=0.5, run_id="run-timeout")
    t.join(5)
    d = results["distributed"]
    assert (d["received"], d["timed_out"]) == (3, 1)
    errors = [f for c in results["cases"] for f in c["failures"] if f.startswith("error:")]
    assert errors == ["error: no result within 0.5 s (timed out)"]
    assert results["summary"]["trials_passed"] == 3


def test_result_not_acknowledged_means_offset_not_committed():
    bus = new_bus()
    coord = Coordinator(SETTINGS, bus)
    producer = bus.producer(SETTINGS.producer_config("test"))
    from datetime import datetime, timedelta, timezone

    from evalh.runner import plan_jobs
    jobs = plan_jobs(MINI, None, 7)
    coord._publish_requests(producer, MINI, "demo", "run-ack", jobs, datetime.now(timezone.utc) + timedelta(minutes=5))
    bus.fail_next_deliveries(1)
    w1 = make_worker(bus, "w1")
    with pytest.raises(DeliveryError, match="not acknowledged|failed"):
        w1.run()
    assert bus.committed(SETTINGS.worker_group) == {}
    w2 = make_worker(bus, "w2", max_messages=4)
    w2.run()
    done = payloads(bus, SETTINGS.results_topic, m.TRIAL_COMPLETED)
    assert sorted(p["trial_id"] for p in done) == sorted(f"run-ack:{c.id}:{t}" for c, t, _ in jobs)


def test_expired_requests_are_skipped():
    bus = new_bus()
    producer = bus.producer({})
    from datetime import datetime, timedelta, timezone

    from evalh.runner import plan_jobs
    Coordinator(SETTINGS, bus)._publish_requests(producer, MINI, "demo", "run-old", plan_jobs(MINI, None, 7),
                                                 datetime.now(timezone.utc) - timedelta(seconds=1))
    w = make_worker(bus, "w1", max_messages=4)
    w.run()
    assert w.stats.expired == 4 and bus.records(SETTINGS.results_topic) == []


def test_run_completed_history_and_trend():
    bus = new_bus()
    baseline = json.loads(BASELINE_PATH.read_text())
    for target, sha in (("demo", "a1b2c3d"), ("demo-regressed", "e4f5a6b"), ("demo", "c7d8e9f")):
        results, _, _ = run_on_memory_bus(MINI, target, target_factory, JUDGE, workers=2, bus=bus)
        gate = compare(results, baseline, GateThresholds())
        publish_run_completed(SETTINGS, bus, results, transport="memory", gate_passed=gate.passed,
                              gate_failures=gate.failures, baseline="baselines/support_agent.json", git_sha=sha)
    runs = bus.records(SETTINGS.runs_topic)
    assert {r.key() for r in runs} == {b"mini"} and len({r.partition() for r in runs}) == 1
    scan = read_runs(SETTINGS, bus, "mini")
    assert [r["git_sha"] for r in scan.runs] == ["a1b2c3d", "e4f5a6b", "c7d8e9f"]
    assert [r["summary"]["pass_rate"] for r in scan.runs] == [1.0, 0.5, 1.0]
    text = format_trend("mini", scan, SETTINGS.runs_topic)
    assert "Pass rate:   1.000 -> 0.500 -> 1.000" in text and "3 run(s)" in text
    assert read_runs(SETTINGS, bus, "other-suite").runs == []


def test_ensure_topics_is_idempotent_and_keeps_run_history():
    bus = MemoryBus()
    first = ensure_topics(SETTINGS, bus)
    second = ensure_topics(SETTINGS, bus)
    assert first[0] == "created evalh.trials (6 partitions)" and all(line.startswith("exists") for line in second)
    assert bus.topic_config("evalh.runs") == {"retention.ms": "-1"}


def test_messages_validate_on_produce_and_consume():
    good = {"schema_version": 1, "type": "trial.completed", "run_id": "r1", "trial_id": "r1:a:1", "case_id": "a",
            "trial": 1, "worker_id": "w", "attempts": 1, "agent_llm": "x", "judge": "y", "completed_at": m.now_iso(),
            "outcome": {"trial": 1, "seed": 3, "passed": True, "failures": [], "checks": [], "judge": None,
                        "trace": Trace(output="ok").to_dict()}}
    value, headers = m.encode(m.TRIAL_COMPLETED, good, producer_id="w")
    assert m.decode(m.TRIAL_COMPLETED, value, headers) == good
    with pytest.raises(m.MessageError, match="outcome/passed"):
        m.encode(m.TRIAL_COMPLETED, {**good, "outcome": {**good["outcome"], "passed": "yes"}}, producer_id="w")
    with pytest.raises(m.MessageError, match="missing schema-version"):
        m.decode(m.TRIAL_COMPLETED, value, [])
    with pytest.raises(m.MessageError, match="expected message type trial.completed"):
        m.decode(m.TRIAL_COMPLETED, value, [("schema-version", b"1"), ("message-type", b"run.completed")])
    # unknown extra fields are allowed (additive changes stay within version 1)
    m.encode(m.TRIAL_COMPLETED, {**good, "new_optional_field": 1}, producer_id="w")


def answer_case(run_case):
    """A target for MINI whose refund case is answered by `run_case`; the status case works."""
    class Target:
        name = "odd"

        def run(self, case_input, seed, case_id=""):
            return run_case() if case_id == "refund" else build_target("demo", STUB)[0].run(case_input, seed, case_id)

    return lambda name: (Target(), "odd agent")


def run_with_one_worker(factory, change_worker=lambda w: None, suite=MINI, **opts):
    bus = new_bus()
    w = make_worker(bus, "w1", factory=factory, **opts)
    change_worker(w)
    t = run_in_thread(w)
    results = Coordinator(SETTINGS, bus).run(suite, "odd", seed=7, timeout_s=10, run_id="run-odd")
    w.stop_event.set()
    t.join(10)
    assert not t.is_alive()
    return bus, w, results


def test_a_result_that_cannot_be_sent_is_dead_lettered_and_does_not_block_the_partition():
    """Messages that are not objects break the schema of the result; every retry would end the same way."""
    bus, w, results = run_with_one_worker(answer_case(lambda: Trace(output="x", messages=["not an object"])))
    d = results["distributed"]
    assert (d["received"], d["dead_lettered"], d["timed_out"]) == (2, 2, 0)
    h = m.header_map(bus.records(SETTINGS.dlq_topic)[0].headers())
    assert h[m.H_DLQ_REASON] == "agent-failed" and "cannot be scored or sent: MessageError" in h[m.H_DLQ_ERROR]
    assert sum(bus.committed(SETTINGS.worker_group).values()) == 4


def test_a_result_larger_than_a_message_is_dead_lettered():
    from confluent_kafka import KafkaError, KafkaException

    def limit(w):  # librdkafka refuses a large message at once, by raising from produce()
        real = w.producer.produce

        def produce(topic, value=None, **kw):
            if len(value or b"") > 100_000:
                raise KafkaException(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))
            return real(topic, value=value, **kw)

        w.producer.produce = produce

    _, _, results = run_with_one_worker(answer_case(lambda: Trace(output="x" * 200_000)), limit)
    d = results["distributed"]
    assert (d["received"], d["dead_lettered"], d["timed_out"]) == (2, 2, 0)
    assert "MessageRefused" in next(c for c in results["cases"] if c["id"] == "refund")["failures"][0]


def test_a_slow_failing_agent_is_not_retried_past_the_window(monkeypatch):
    """Otherwise one trial outlives max.poll.interval.ms and a second worker runs it again."""
    calls = []

    def slow():
        calls.append(1)
        clock["now"] += 60
        raise ConnectionError("timed out")

    clock = {"now": 1000.0}
    w = make_worker(new_bus(), "w1", factory=answer_case(slow))
    monkeypatch.setattr("evalh.distributed.worker.time.monotonic", lambda: clock["now"])
    trace, attempts = w._run_with_retries(MINI.cases[1], 1, w.target_factory("odd")[0], "2999-01-01T00:00:00+00:00")
    assert trace.error and attempts == len(calls) == 2
    # The longest trial the default timeouts allow stays below the poll interval.
    longest = w.opts.retry_window_s + (6 + 2) * (60 + 2 * 10)
    assert longest < SETTINGS.worker_consumer_config("c")["max.poll.interval.ms"] / 1000


def test_run_completed_carries_the_lost_trials_and_the_whole_summary():
    bus, _, results = run_with_one_worker(answer_case(lambda: (_ for _ in ()).throw(ConnectionError("refused"))),
                                          max_attempts=1)
    publish_run_completed(SETTINGS, bus, results, transport="memory", gate_passed=False, gate_failures=["x"],
                          gate_metrics=[{"metric": "pass rate", "ok": False}], baseline="b.json", git_sha=None)
    run = payloads(bus, SETTINGS.runs_topic, m.RUN_COMPLETED)[0]
    assert [(e["case_id"], e["outcome"]["trial"]) for e in run["error_trials"]] == [("refund", 1), ("refund", 2)]
    assert run["error_trials"][0]["outcome"]["failures"][0].startswith("error: dead-lettered")
    assert run["summary"]["trial_errors"] == 2 and run["summary"]["by_tag"] and run["summary"]["latency_ms"]["p50"]
    assert run["gate"]["metrics"] == [{"metric": "pass rate", "ok": False}]


def test_a_trend_that_ran_out_of_time_says_so():
    bus = new_bus()
    results, _, _ = run_on_memory_bus(MINI, "demo", target_factory, JUDGE, workers=1, bus=bus)
    publish_run_completed(SETTINGS, bus, results, transport="memory", gate_passed=None, gate_failures=[],
                          baseline=None, git_sha=None)
    whole = read_runs(SETTINGS, bus, "mini")
    assert whole.complete and "partial" not in format_trend("mini", whole, "t")
    cut = read_runs(SETTINGS, bus, "mini", timeout_s=0.0)
    assert not cut.complete and "note: partial" in format_trend("mini", cut, "t")
