# Author: Animesh Kumar Dubey

"""Integration tests against Kafka (KAFKA_BOOTSTRAP_SERVERS).

Every test run creates its own topics (unique prefix) through the admin API, waits for partition
leaders, and uses a unique consumer group, so runs never see each other's records.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import uuid
from dataclasses import replace
from pathlib import Path

import pytest

from incident_agents.events.bus import (
    EVENT_TYPES,
    KafkaPublisher,
    Record,
    consumer_config,
    decode,
    header,
)
from incident_agents.events.worker import AlertWorker
from incident_agents.models import Alert
from incident_agents.service import IncidentService

from .conftest import DATABASE_URL, KAFKA

pytestmark = pytest.mark.kafka
ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def kafka_env():
    if not KAFKA:
        pytest.skip("KAFKA_BOOTSTRAP_SERVERS is not set")
    from confluent_kafka.admin import AdminClient, NewTopic

    prefix = f"ops.test{uuid.uuid4().hex[:8]}."
    topics = [prefix + t for t in EVENT_TYPES] + [prefix + "alert.fired.dlt"]
    admin = AdminClient({"bootstrap.servers": KAFKA})
    futures = admin.create_topics(
        [NewTopic(t, num_partitions=3, replication_factor=1) for t in topics]
    )
    for f in futures.values():
        f.result(30)
    deadline = time.time() + 30
    while time.time() < deadline:
        meta = admin.list_topics(timeout=5)
        ready = all(
            t in meta.topics
            and len(meta.topics[t].partitions) == 3
            and all(p.leader >= 0 for p in meta.topics[t].partitions.values())
            for t in topics
        )
        if ready:
            break
        time.sleep(0.2)
    else:
        pytest.fail("topic leaders were not elected in time")
    try:
        yield {
            "prefix": prefix,
            "group": f"ops-agents-test-{uuid.uuid4().hex[:8]}",
            "topics": topics,
        }
    finally:
        for f in admin.delete_topics(topics).values():
            try:
                f.result(30)
            except Exception:  # noqa: BLE001 - best effort cleanup
                pass


def _settings_for(platform, env, **extra):
    return platform.settings.with_(
        kafka_bootstrap_servers=KAFKA,
        kafka_topic_prefix=env["prefix"],
        kafka_group=env["group"],
        kafka_retry_backoff_ms=10,
        **extra,
    )


def _consumer(settings, topics, group=None):
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(consumer_config(settings, group=group))
    consumer.subscribe(topics)
    deadline = time.time() + 30
    while not consumer.assignment() and time.time() < deadline:
        msg = consumer.poll(0.2)  # join the group and wait for the partition assignment
        if msg is not None and not msg.error():
            # a record arrived while joining: rewind so that the test still sees it
            consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
    assert consumer.assignment(), "no partitions assigned"
    return consumer


def _drain(consumer, want: int | None = None, timeout: float = 30.0, quiet: float = 3.0) -> list:
    """Read ``want`` records, or (when ``want`` is None) until nothing arrives for ``quiet`` s."""
    out = []
    deadline = time.time() + timeout
    last = time.time()
    while time.time() < deadline:
        if want is not None and len(out) >= want:
            break
        if want is None and out and time.time() - last > quiet:
            break
        msg = consumer.poll(0.5)
        if msg is not None and not msg.error():
            out.append(msg)
            last = time.time()
    return out


def _kafka_platform(make_platform, env, **extra):
    platform = make_platform()
    settings = _settings_for(platform, env, **extra)
    publisher = KafkaPublisher(settings, platform.schemas)
    return replace(platform, settings=settings, publisher=publisher)


def test_alert_through_kafka_to_a_mitigated_incident(make_platform, kafka_env, schemas):
    platform = _kafka_platform(make_platform, kafka_env)
    s = platform.settings
    service = IncidentService(platform)
    scenario = platform.scenarios["s11-upstream-payment-provider"]
    alert = service.alert_for(scenario)
    platform.publisher.publish(
        "alert.fired", alert.service, {"alert": alert.model_dump(mode="json")}, wait=True
    )
    consumer = _consumer(s, [s.topic("alert.fired")])
    worker = AlertWorker(service, consumer, platform.publisher, platform.schemas)
    try:
        deadline = time.time() + 30
        while worker.counters["runs"] == 0 and time.time() < deadline:
            worker.poll_once(0.5)
    finally:
        consumer.close()
    assert worker.counters == {
        "processed": 1,
        "deduplicated": 0,
        "dead_lettered": 0,
        "retries": 0,
        "runs": 1,
    }
    incident_id = platform.store.incident_for_alert(alert.alert_id)
    assert service.state_of(incident_id).status == "awaiting_approval"  # failover is high risk
    service.decide_approval(incident_id, "approve", "test-approver", "integration test")
    state = service.state_of(incident_id)
    assert state.status == "mitigated"
    platform.publisher.flush(10)
    topics = [s.topic(t) for t in ("incident.updated", "action.requested", "action.executed")]
    reader = _consumer(s, topics, group=f"reader-{uuid.uuid4().hex[:6]}")
    try:
        msgs = _drain(reader)
    finally:
        reader.close()
    kinds = {header(m.headers(), "event-type") for m in msgs}
    assert kinds == {"incident.updated", "action.requested", "action.executed"}
    for m in msgs:
        data = decode(schemas, m.value(), m.headers(), header(m.headers(), "event-type"))
        assert m.key().decode() == state.incident_id == data["incident_id"]
        assert header(m.headers(), "correlation-id") == state.run_id
    assert any(json.loads(m.value()).get("status") == "mitigated" for m in msgs)


def test_poison_records_go_to_the_dlt_with_error_headers(make_platform, kafka_env):
    platform = _kafka_platform(make_platform, kafka_env)
    s = platform.settings
    service = IncidentService(platform)
    publisher = platform.publisher
    publisher.produce_raw(
        Record(s.topic("alert.fired"), b"checkout", b"{not json", [("schema-version", b"1")])
    )
    unknown = Alert(
        service="checkout",
        signal="error_rate",
        summary="x",
        value=1.0,
        scenario="s99-does-not-exist",
    )
    publisher.publish(
        "alert.fired", "checkout", {"alert": unknown.model_dump(mode="json")}, wait=True
    )
    consumer = _consumer(s, [s.topic("alert.fired")])
    worker = AlertWorker(service, consumer, publisher, platform.schemas)
    try:
        deadline = time.time() + 30
        while worker.counters["dead_lettered"] < 2 and time.time() < deadline:
            worker.poll_once(0.5)
        committed = consumer.committed(consumer.assignment(), timeout=10)
    finally:
        consumer.close()
    assert worker.counters["dead_lettered"] == 2 and worker.counters["processed"] == 0
    assert sum(max(tp.offset, 0) for tp in committed) == 2  # both offsets committed
    reader = _consumer(s, [s.topic("alert.fired") + ".dlt"], group=f"dlt-{uuid.uuid4().hex[:6]}")
    try:
        dead = _drain(reader, 2)
    finally:
        reader.close()
    assert len(dead) == 2
    for m in dead:
        assert m.key() == b"checkout"
        assert header(m.headers(), "dlt-reason") == "poison"
        assert header(m.headers(), "original-topic") == s.topic("alert.fired")
        assert header(m.headers(), "consumer-group") == kafka_env["group"]
        assert header(m.headers(), "attempts") == "1"
        assert header(m.headers(), "original-offset") is not None
    types = {header(m.headers(), "error-type") for m in dead}
    assert types == {"PoisonRecord", "UnknownScenario"}


def test_errors_that_persist_are_retried_then_dead_lettered(make_platform, kafka_env):
    platform = _kafka_platform(make_platform, kafka_env, kafka_max_attempts=3)
    s = platform.settings
    service = IncidentService(platform)
    calls = {"n": 0}

    def broken(*a, **kw):
        calls["n"] += 1
        raise RuntimeError("this alert cannot be handled")

    service.handle_alert = broken  # type: ignore[method-assign]
    scenario = platform.scenarios["s01-bad-deploy-checkout"]
    alert = service.alert_for(scenario)
    platform.publisher.publish(
        "alert.fired", alert.service, {"alert": alert.model_dump(mode="json")}, wait=True
    )
    consumer = _consumer(s, [s.topic("alert.fired")])
    worker = AlertWorker(service, consumer, platform.publisher, platform.schemas)
    try:
        deadline = time.time() + 30
        while worker.counters["dead_lettered"] == 0 and time.time() < deadline:
            worker.poll_once(0.5)
    finally:
        consumer.close()
    assert calls["n"] == 3 and worker.counters["retries"] == 2
    reader = _consumer(s, [s.topic("alert.fired") + ".dlt"], group=f"dlt-{uuid.uuid4().hex[:6]}")
    try:
        dead = _drain(reader, 1)
    finally:
        reader.close()
    assert header(dead[0].headers(), "dlt-reason") == "retries_exhausted"
    assert header(dead[0].headers(), "error-type") == "RuntimeError"
    assert header(dead[0].headers(), "attempts") == "3"
    assert header(dead[0].headers(), "event-type") == "alert.fired"  # original headers are kept


def test_uncommitted_record_is_redelivered_and_deduplicated(make_platform, kafka_env):
    """A worker dies after the DB write but before the commit: the record comes back to the next
    member of the group, and the alert id makes the second delivery a no-op."""
    platform = _kafka_platform(make_platform, kafka_env)
    s = platform.settings
    service = IncidentService(platform)
    scenario = platform.scenarios["s05-memory-leak-recommendations"]
    alert = service.alert_for(scenario)
    platform.publisher.publish(
        "alert.fired", alert.service, {"alert": alert.model_dump(mode="json")}, wait=True
    )
    first = _consumer(s, [s.topic("alert.fired")])
    msgs = _drain(first, 1)
    assert len(msgs) == 1
    service.handle_alert(alert, run=False)  # the DB write happened ...
    first.close()  # ... and the process died before committing
    second = _consumer(s, [s.topic("alert.fired")])
    worker = AlertWorker(service, second, platform.publisher, platform.schemas)
    try:
        deadline = time.time() + 30
        while worker.counters["processed"] == 0 and time.time() < deadline:
            worker.poll_once(0.5)
    finally:
        second.close()
    assert worker.counters["processed"] == 1 and worker.counters["deduplicated"] == 1
    assert len(platform.store.list_incidents()) == 1


def test_alerts_for_one_service_share_a_partition(make_platform, kafka_env):
    platform = _kafka_platform(make_platform, kafka_env)
    s = platform.settings
    service = IncidentService(platform)
    for sid in ("s01-bad-deploy-checkout", "s11-upstream-payment-provider"):
        scenario = platform.scenarios[sid]
        for _ in range(3):
            alert = service.alert_for(scenario)
            platform.publisher.publish(
                "alert.fired", alert.service, {"alert": alert.model_dump(mode="json")}, wait=True
            )
    reader = _consumer(s, [s.topic("alert.fired")], group=f"r-{uuid.uuid4().hex[:6]}")
    try:
        msgs = _drain(reader, 6)
    finally:
        reader.close()
    by_key: dict[bytes, set[int]] = {}
    for m in msgs:
        by_key.setdefault(m.key(), set()).add(m.partition())
    assert len(msgs) == 6 and all(len(parts) == 1 for parts in by_key.values())


def test_cli_produce_alert_and_worker(kafka_env, tmp_path):
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in {"DATABASE_URL", "REDIS_URL", "LLM_PROVIDER"}
    }
    env.update(
        KAFKA_BOOTSTRAP_SERVERS=KAFKA,
        KAFKA_TOPIC_PREFIX=kafka_env["prefix"],
        KAFKA_GROUP=kafka_env["group"],
        PYTHONPATH=str(ROOT),
        AGENTOPS_STATE_FILE=str(tmp_path / "state.json"),
    )
    py = [sys.executable, "-m", "incident_agents"]
    out = subprocess.run(
        [*py, "produce-alert", "s01"], cwd=ROOT, env=env, capture_output=True, text=True, timeout=60
    )
    assert out.returncode == 0, out.stderr
    assert kafka_env["prefix"] + "alert.fired" in out.stdout
    out = subprocess.run(
        [*py, "worker", "--idle-exit", "4"],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert out.returncode == 0, out.stderr
    counters = json.loads(out.stdout.strip().splitlines()[-1])
    assert counters["processed"] == 1 and counters["runs"] == 1


def test_cli_create_topics_is_idempotent():
    if not KAFKA:
        pytest.skip("KAFKA_BOOTSTRAP_SERVERS is not set")
    from confluent_kafka.admin import AdminClient

    prefix = f"ops.test{uuid.uuid4().hex[:8]}."
    env = {
        **os.environ,
        "KAFKA_BOOTSTRAP_SERVERS": KAFKA,
        "KAFKA_TOPIC_PREFIX": prefix,
        "PYTHONPATH": str(ROOT),
    }
    cmd = [sys.executable, "-m", "incident_agents", "create-topics", "--partitions", "2"]
    admin = AdminClient({"bootstrap.servers": KAFKA})
    try:
        first = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, timeout=60)
        assert first.returncode == 0, first.stderr
        assert first.stdout.count("created") == 5
        again = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, timeout=60)
        assert again.returncode == 0 and again.stdout.count("exists") == 5
        meta = admin.list_topics(timeout=10).topics
        assert len(meta[prefix + "alert.fired"].partitions) == 2
        assert len(meta[prefix + "alert.fired.dlt"].partitions) == 1
    finally:
        names = [t for t in admin.list_topics(timeout=10).topics if t.startswith(prefix)]
        if names:
            for f in admin.delete_topics(names).values():
                f.result(30)


@pytest.mark.postgres
def test_sigterm_ends_the_worker_between_nodes_and_the_next_one_finishes_the_run(
    kafka_env, pg_schema
):
    """A rolling update: the pod gets SIGTERM while a run is going on. It must stop taking alerts,
    leave the run at a checkpoint and exit; a new worker resumes the run within seconds."""
    from incident_agents.store.postgres import PgStore

    env = {k: v for k, v in os.environ.items() if k not in {"REDIS_URL", "LLM_PROVIDER"}}
    env.update(
        KAFKA_TOPIC_PREFIX=kafka_env["prefix"],
        KAFKA_GROUP=kafka_env["group"],
        DB_SCHEMA=pg_schema,
        PYTHONPATH=str(ROOT),
        PYTHONUNBUFFERED="1",
    )
    slow = (
        "import sys, time; from incident_agents import cli, service; "
        "real = service.IncidentService.resume; "
        "service.IncidentService.resume = "
        "lambda self, run, **kw: real(self, run, step_delay_s=0.4); "
        "sys.exit(cli.main(['worker']))"
    )
    produce = [sys.executable, "-m", "incident_agents", "produce-alert"]
    subprocess.run([*produce, "s05"], cwd=ROOT, env=env, check=True, timeout=60)
    worker = subprocess.Popen(
        [sys.executable, "-c", slow], cwd=ROOT, env=env, stdout=subprocess.PIPE, text=True
    )
    store = PgStore(DATABASE_URL, pg_schema, pool_max=2)
    try:

        def wait_for(condition, seconds=40):
            deadline = time.time() + seconds
            while time.time() < deadline:
                incidents = store.list_incidents()
                runs = [r for i in incidents for r in store.runs_for(i["id"])]
                if runs and condition(runs[0]):
                    return runs[0]
                time.sleep(0.05)
            raise AssertionError(f"not reached: {store.list_incidents()}")

        wait_for(lambda r: r["last_seq"] >= 2)
        worker.send_signal(signal.SIGTERM)
        out, _ = worker.communicate(timeout=20)
        assert worker.returncode == 0, out
        assert json.loads(out.strip().splitlines()[-1])["processed"] == 1  # it said goodbye
        stopped = wait_for(lambda r: True)
        assert stopped["status"] == "running" and 2 <= stopped["last_seq"] < 8
        subprocess.run([*produce, "s26"], cwd=ROOT, env=env, check=True, timeout=60)
        out = subprocess.run(
            [*produce[:-1], "worker", "--stale-after", "0", "--idle-exit", "6"],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert out.returncode == 0, out.stderr
        assert store.get_run(stopped["id"])["status"] == "mitigated"
        assert sorted(i["status"] for i in store.list_incidents()) == ["mitigated", "resolved"]
    finally:
        worker.kill()
        store.close()
