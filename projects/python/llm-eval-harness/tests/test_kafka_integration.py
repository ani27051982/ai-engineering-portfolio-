"""Integration tests against a real Kafka broker. Skipped unless KAFKA_BOOTSTRAP_SERVERS is set.

    KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m pytest -m kafka

Every run uses its own topic names and worker group (random suffix), creates the topics with the admin
client and deletes them afterwards, so reruns against the same broker do not collide.
"""

import json
import os
import threading
import time
import uuid

import pytest

from evalh.distributed import messages as m
from evalh.distributed.coordinator import Coordinator, publish_run_completed
from evalh.distributed.kafka_client import (ConfluentFactory, KafkaSettings, KafkaUnavailable, ensure_topics,
                                            partitions_of)
from evalh.distributed.trend import read_runs
from evalh.distributed.worker import Worker, WorkerOptions
from evalh.gate import GateThresholds, compare
from evalh.judge import StandInJudge
from evalh.runner import run_suite
from evalh.wiring import build_target
from tests.conftest import BASELINE_PATH, comparable

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "")
pytestmark = [
    pytest.mark.kafka,
    pytest.mark.skipif(not BOOTSTRAP, reason="needs a Kafka broker: set KAFKA_BOOTSTRAP_SERVERS"),
]

STUB = {"LLM_PROVIDER": "stub"}
JUDGE = StandInJudge()


@pytest.fixture(scope="module")
def kafka():
    suffix = uuid.uuid4().hex[:8]
    settings = KafkaSettings.from_env({
        "KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP,
        "KAFKA_TOPIC_TRIALS": f"evalh-it-{suffix}.trials",
        "KAFKA_TOPIC_RESULTS": f"evalh-it-{suffix}.results",
        "KAFKA_TOPIC_RUNS": f"evalh-it-{suffix}.runs",
        "KAFKA_TOPIC_DLQ": f"evalh-it-{suffix}.trials.dlq",
        "KAFKA_WORKER_GROUP": f"evalh-it-workers-{suffix}",
        "KAFKA_CLIENT_ID": f"evalh-it-{suffix}",
        "KAFKA_DELIVERY_TIMEOUT_S": "20",
    })
    factory = ConfluentFactory()
    ensure_topics(settings, factory, timeout_s=20)
    probe = factory.consumer(settings.reader_consumer_config("evalh-it-probe", f"evalh-it-probe-{suffix}"))
    try:
        for topic in settings.topic_partitions():  # wait until every new topic has leaders
            deadline = time.monotonic() + 30
            while True:
                try:
                    partitions_of(probe, topic, timeout_s=5)
                    break
                except KafkaUnavailable:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.5)
    finally:
        probe.close()
    yield settings, factory
    admin = factory.admin(settings.admin_config())
    for fut in admin.delete_topics(list(settings.topic_partitions()), operation_timeout=10).values():
        try:
            fut.result(timeout=15)
        except Exception:
            pass


@pytest.fixture(scope="module")
def workers(kafka):
    settings, factory = kafka
    pool, logs = [], []
    for i in (1, 2):
        w = Worker(settings, factory, lambda name: build_target(name, STUB), JUDGE, worker_id=f"it-worker-{i}",
                   options=WorkerOptions(poll_timeout_s=0.5, stats_interval_s=3600, backoff_s=0.1),
                   log=logs.append)
        t = threading.Thread(target=w.run, daemon=True)
        t.start()
        pool.append((w, t))
    yield pool
    for w, _ in pool:
        w.stop_event.set()
    for _, t in pool:
        t.join(30)


@pytest.mark.parametrize("target", ["demo", "demo-regressed"])
def test_coordinator_and_two_workers_match_in_process_run(kafka, workers, demo_suite, target):
    settings, factory = kafka
    results = Coordinator(settings, factory).run(demo_suite, target, seed=7, timeout_s=120)
    agent, label = build_target(target, STUB)
    expected = run_suite(demo_suite, agent, JUDGE, seed=7, agent_llm=label)

    d = results["distributed"]
    assert (d["expected"], d["received"], d["timed_out"], d["dead_lettered"]) == (54, 54, 0, 0)
    assert comparable(results) == comparable(expected)
    baseline = json.loads(BASELINE_PATH.read_text())
    got, want = compare(results, baseline, GateThresholds()), compare(expected, baseline, GateThresholds())
    assert (got.passed, got.failures) == (want.passed, want.failures)
    assert got.passed is (target == "demo")


def test_poison_request_goes_to_dead_letter_topic(kafka, workers):
    settings, factory = kafka
    key = f"poison-{uuid.uuid4().hex[:6]}"
    producer = factory.producer(settings.producer_config("evalh-it-poison"))
    producer.produce(settings.trials_topic, value=b"{not json", key=key.encode(), headers=[("schema-version", b"1")])
    assert producer.flush(20) == 0

    reader = factory.consumer(settings.reader_consumer_config("evalh-it-dlq", f"evalh-it-dlq-{uuid.uuid4().hex[:6]}"))
    reader.assign([factory.topic_partition(settings.dlq_topic, p, -2)
                   for p in partitions_of(reader, settings.dlq_topic)])
    found = None
    deadline = time.monotonic() + 60
    try:
        while found is None and time.monotonic() < deadline:
            msg = reader.poll(0.5)
            if msg is not None and msg.error() is None and msg.key() == key.encode():
                found = msg
    finally:
        reader.close()
    assert found is not None, "no dead letter within 60 s"
    h = m.header_map(found.headers())
    assert h[m.H_DLQ_REASON] == "poison" and "value is not JSON" in h[m.H_DLQ_ERROR]
    assert h[m.H_DLQ_TOPIC] == settings.trials_topic and found.value() == b"{not json"


def test_run_completed_is_readable_as_a_trend(kafka, demo_suite):
    settings, factory = kafka
    for target, sha in (("demo", "it-sha-1"), ("demo-regressed", "it-sha-2")):
        agent, label = build_target(target, STUB)
        results = run_suite(demo_suite, agent, JUDGE, seed=7, agent_llm=label)
        gate = compare(results, json.loads(BASELINE_PATH.read_text()), GateThresholds())
        publish_run_completed(settings, factory, results, transport="kafka", gate_passed=gate.passed,
                              gate_failures=gate.failures, baseline="baselines/support_agent.json", git_sha=sha)
    scan = read_runs(settings, factory, demo_suite.suite, timeout_s=30)
    assert [r["git_sha"] for r in scan.runs] == ["it-sha-1", "it-sha-2"]
    assert [r["summary"]["pass_rate"] for r in scan.runs] == [1.0, 0.3333]
    assert [r["gate"]["passed"] for r in scan.runs] == [True, False]
