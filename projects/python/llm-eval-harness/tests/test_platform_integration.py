# Author: Animesh Kumar Dubey

"""End to end with real Postgres, Redis and Kafka. Skipped unless all three are configured.

    DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/eval_harness REDIS_URL=redis://localhost:6379/4 \
    KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m pytest tests/test_platform_integration.py

A coordinator (`evalh run --transport kafka`, through the CLI) fans the demo suite out to two workers that
judge through the Redis cache; `evalh results-sink` persists trial.completed and run.completed to Postgres;
the trend is then read from Postgres, and a second run gates against the first one stored in Postgres and
gets every judge verdict from the cache. Topics, worker and sink groups, schema and key prefix are unique
to the run and removed afterwards.
"""

import json
import os
import threading
import time
import uuid

import pytest

from evalh.cli import main
from evalh.distributed.kafka_client import ConfluentFactory, KafkaSettings, KafkaUnavailable, ensure_topics, \
    partitions_of
from evalh.distributed.worker import Worker, WorkerOptions
from evalh.store.sink import ResultsSink
from evalh.wiring import build_judge, build_target
from tests.conftest import BASELINE_PATH, DATABASE_URL, REDIS_URL, SUITE_PATH

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "")
pytestmark = [
    pytest.mark.postgres, pytest.mark.redis, pytest.mark.kafka,
    pytest.mark.skipif(not (BOOTSTRAP and DATABASE_URL and REDIS_URL),
                       reason="needs DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS"),
]


@pytest.fixture(scope="module")
def stack(pg_env, redis_env):
    pg, store = pg_env
    rd, redis_client, prefix = redis_env
    suffix = uuid.uuid4().hex[:8]
    env = {**pg, **rd, "LLM_PROVIDER": "stub", "KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP,
           "KAFKA_TOPIC_TRIALS": f"evalh-pit-{suffix}.trials", "KAFKA_TOPIC_RESULTS": f"evalh-pit-{suffix}.results",
           "KAFKA_TOPIC_RUNS": f"evalh-pit-{suffix}.runs", "KAFKA_TOPIC_DLQ": f"evalh-pit-{suffix}.trials.dlq",
           "KAFKA_WORKER_GROUP": f"evalh-pit-workers-{suffix}", "KAFKA_CLIENT_ID": f"evalh-pit-{suffix}",
           "KAFKA_DELIVERY_TIMEOUT_S": "20", "GIT_BRANCH": "main"}
    settings, factory = KafkaSettings.from_env(env), ConfluentFactory()
    ensure_topics(settings, factory, timeout_s=20)
    probe = factory.consumer(settings.reader_consumer_config("evalh-pit-probe", f"evalh-pit-probe-{suffix}"))
    try:
        for topic in settings.topic_partitions():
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

    threads, stoppers, logs, pool = [], [], [], []
    for i in (1, 2):
        w = Worker(settings, factory, lambda name: build_target(name, env), build_judge(env),
                   worker_id=f"pit-worker-{i}", log=logs.append,
                   options=WorkerOptions(poll_timeout_s=0.5, stats_interval_s=3600))
        threads.append(threading.Thread(target=w.run, daemon=True))
        stoppers.append(w.stop_event)
        pool.append(w)
    sink = ResultsSink(settings, factory, store, group_id=f"evalh-pit-sink-{suffix}", log=logs.append,
                       poll_timeout_s=0.5)
    threads.append(threading.Thread(target=sink.run, daemon=True))
    stoppers.append(sink.stop_event)
    for t in threads:
        t.start()
    try:
        wait_for_assignments(settings, factory)
        yield env, store, sink
    finally:
        for s in stoppers:
            s.set()
        for t in threads:
            t.join(30)
        admin = factory.admin(settings.admin_config())
        for fut in admin.delete_topics(list(settings.topic_partitions()), operation_timeout=10).values():
            try:
                fut.result(timeout=15)
            except Exception:
                pass


def wait_for_assignments(settings, factory, members=2, timeout_s=60.0):
    """Block until the worker group is stable with every worker holding partitions.

    Without this a fast run can finish on the first worker before the second one joins the group.
    The broker is asked through the admin client, so the worker threads are not touched.
    """
    from confluent_kafka import ConsumerGroupState

    admin = factory.admin(settings.admin_config())
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            desc = admin.describe_consumer_groups([settings.worker_group])[settings.worker_group].result(timeout=10)
            if (desc.state == ConsumerGroupState.STABLE and len(desc.members) == members
                    and all(m.assignment.topic_partitions for m in desc.members)):
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise AssertionError(f"worker group {settings.worker_group} did not settle within {timeout_s} s")

def wait_until_stored(store, run_id, *, trials=54, timeout_s=60.0):
    deadline = time.monotonic() + timeout_s
    counts = {}
    while time.monotonic() < deadline:
        counts = store.run_counts(run_id)
        if counts.get("status") == "completed" and counts.get("trials") == trials:
            return counts
        time.sleep(0.5)
    raise AssertionError(f"run {run_id} not persisted within {timeout_s} s: {counts}")


def test_distributed_runs_persist_to_postgres_and_reuse_the_judge_cache(stack, tmp_path, capsys):
    env, store, sink = stack
    first_out = tmp_path / "first"
    code = main(["run", str(SUITE_PATH), "--target", "demo", "--transport", "kafka", "--timeout", "120",
                 "--baseline", str(BASELINE_PATH), "--out", str(first_out)], {**env, "GIT_SHA": "pit-sha-1"})
    out = capsys.readouterr()
    assert code == 0 and "Gate: PASS" in out.out
    assert "stored by `evalh results-sink`" in out.out and "Run lock" in out.err
    first = json.loads((first_out / "results.json").read_text())
    d = first["distributed"]
    assert (d["expected"], d["received"], d["timed_out"], d["dead_lettered"]) == (54, 54, 0, 0)
    assert len(d["workers"]) == 2  # both workers took part

    counts = wait_until_stored(store, d["run_id"])
    assert (counts["case_results"], counts["judge_scores"], counts["gate_passed"]) == (18, 18, True)
    stored_workers = store._query("SELECT DISTINCT worker_id FROM trials WHERE run_id = %s", (d["run_id"],))
    assert {r["worker_id"] for r in stored_workers} == set(d["workers"])

    # Trend straight from Postgres (DATABASE_URL is set, so the default source is Postgres).
    assert main(["trend", "support-agent"], env) == 0
    trend = capsys.readouterr().out
    assert "1 run(s) on Postgres (schema evalh_it_" in trend and d["run_id"] in trend and "pit-sha-" in trend

    # Second run: gated against the first run stored in Postgres, every verdict from the Redis cache.
    second_out = tmp_path / "second"
    code = main(["run", str(SUITE_PATH), "--target", "demo", "--transport", "kafka", "--timeout", "120",
                 "--baseline-from-db", "--out", str(second_out)], {**env, "GIT_SHA": "pit-sha-2"})
    out = capsys.readouterr().out
    assert code == 0 and f"Regression gate vs postgres: latest passing run on main ({d['run_id']}" in out
    assert "Judge cache (Redis): 18 hit(s), 0 miss(es)" in out
    second = json.loads((second_out / "results.json").read_text())
    assert second["summary"]["judge_cache"] == {"hits": 18, "misses": 0, "unavailable": 0}
    counts = wait_until_stored(store, second["distributed"]["run_id"])
    assert counts["judge_cache_hits"] == 18

    assert main(["trend", "support-agent", "--by-case"], env) == 0
    trend = capsys.readouterr().out
    assert "2 run(s) on Postgres" in trend and "Pass rate:   1.000 -> 1.000" in trend
    assert sink.saved.trials_inserted == 108 and sink.saved.runs_completed == 2
