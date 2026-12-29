# Author: Animesh Kumar Dubey

"""Kafka (needs KAFKA_BOOTSTRAP_SERVERS; the end-to-end test also needs DATABASE_URL).

Each test uses its own topic prefix and consumer groups, creates its topics through the
admin API, waits for partition leaders, and deletes the topics afterwards."""

from __future__ import annotations

import time
from dataclasses import replace

import pytest

from sqlagent.cache import MemoryCache
from sqlagent.config import Settings
from sqlagent.events.kafka import ensure_topics, make_consumer, make_producer, topic_specs
from sqlagent.events.publisher import EventPublisher, KafkaEvents
from sqlagent.events.schemas import header_map
from sqlagent.events.worker import audit_worker, feedback_worker
from sqlagent.runtime import Runtime
from sqlagent.store.memory import MemoryAppStore

from .conftest import KAFKA_BOOTSTRAP_SERVERS, unique
from .test_events import GUARD, feedback_event, query_event
from .test_outages import Store

pytestmark = pytest.mark.kafka


@pytest.fixture
def kafka_settings():
    if not KAFKA_BOOTSTRAP_SERVERS:
        pytest.skip("KAFKA_BOOTSTRAP_SERVERS is not set")
    settings = replace(
        Settings.from_env({"KAFKA_BOOTSTRAP_SERVERS": KAFKA_BOOTSTRAP_SERVERS}),
        topic_prefix=unique("sqlt") + ".",
        kafka_max_attempts=2,
        kafka_backoff_ms=50,
    )
    created = ensure_topics(settings)
    wait_for_leaders(settings, created)
    yield settings
    from confluent_kafka.admin import AdminClient

    admin = AdminClient(settings.kafka_client_config())
    for future in admin.delete_topics([t.name for t in topic_specs(settings)], operation_timeout=10).values():
        try:
            future.result(10)
        except Exception:
            pass


def wait_for_leaders(settings, topics, timeout_s: float = 20.0) -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient(settings.kafka_client_config())
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        meta = admin.list_topics(timeout=5)
        if all(
            t in meta.topics
            and meta.topics[t].partitions
            and all(p.leader >= 0 for p in meta.topics[t].partitions.values())
            for t in topics
        ):
            return
        time.sleep(0.2)
    raise TimeoutError(f"no partition leaders for {topics}")


def drain(settings, topic: str, expected: int, timeout_s: float = 20.0) -> list:
    consumer = make_consumer(settings, unique("reader"), "reader")
    consumer.subscribe([topic])
    out, deadline = [], time.monotonic() + timeout_s
    while len(out) < expected and time.monotonic() < deadline:
        msg = consumer.poll(0.5)
        if msg is not None and msg.error() is None:
            out.append(msg)
    consumer.close()
    return out


def publisher(settings, role="test"):
    return EventPublisher(make_producer(settings, role), role, 10.0)


def run_worker(worker, expected: int, timeout_s: float = 30.0) -> list[str]:
    worker.start()
    outcomes, deadline = [], time.monotonic() + timeout_s
    while len(outcomes) < expected and time.monotonic() < deadline:
        out = worker.poll_once(0.5)
        if out is not None:
            outcomes.append(out)
    worker.consumer.close()
    return outcomes


def test_topics_exist_with_partitions(kafka_settings):
    from confluent_kafka.admin import AdminClient

    meta = AdminClient(kafka_settings.kafka_client_config()).list_topics(timeout=5)
    assert len(meta.topics[kafka_settings.topic_query_executed].partitions) == 3
    assert len(meta.topics[kafka_settings.topic_query_executed_dlt].partitions) == 1
    assert ensure_topics(kafka_settings) == []


def test_publish_keyed_by_user_with_headers(kafka_settings):
    events = KafkaEvents(publisher(kafka_settings, "api"), kafka_settings)
    events.query_executed(query_event(user="it-alice"))
    [msg] = drain(kafka_settings, kafka_settings.topic_query_executed, 1)
    meta = header_map(msg.headers())
    assert msg.key() == b"it-alice" and meta["event-type"] == "sql.query.executed"
    assert meta["producer"] == "texttosql-api" and meta["correlation-id"] == "q" * 32


def test_audit_worker_commits_and_ignores_redelivery(kafka_settings):
    pub = publisher(kafka_settings)
    for _ in range(2):
        pub.publish(kafka_settings.topic_query_executed, "it-bob", "sql.query.executed", query_event(user="it-bob"))
    store = MemoryAppStore()
    group = unique("audit")
    worker = audit_worker(make_consumer(kafka_settings, group, "audit"), pub, kafka_settings, store)
    assert run_worker(worker, 2) == ["ok", "duplicate"]
    # a new consumer in the same group sees nothing: the offsets were committed after the write
    again = audit_worker(make_consumer(kafka_settings, group, "audit"), pub, kafka_settings, store)
    assert run_worker(again, 1, timeout_s=6) == []


def test_records_wait_in_kafka_while_the_database_is_away(kafka_settings):
    pub = publisher(kafka_settings)
    for i in range(3):
        event = query_event(user="it-eve", event_id=f"event-{i:04d}", query_id=f"query-{i:04d}")
        pub.publish(kafka_settings.topic_query_executed, "it-eve", "sql.query.executed", event)
    store = Store(*[ConnectionError("away")] * 3)
    consumer = make_consumer(kafka_settings, unique("audit"), "audit")
    worker = audit_worker(consumer, pub, kafka_settings, store)
    assert run_worker(worker, 6) == ["waiting"] * 3 + ["ok"] * 3
    assert [q.event_id for q in store.queries.values()] == ["event-0000", "event-0001", "event-0002"]
    assert worker.stats.dead_lettered == 0 and worker.stats.committed == 3


def test_poison_message_is_dead_lettered(kafka_settings):
    producer = make_producer(kafka_settings, "poison")
    producer.produce(
        kafka_settings.topic_query_executed,
        key=b"it-x",
        value=b"{oops",
        headers=[("event-type", b"sql.query.executed")],
    )
    producer.flush(10)
    pub = publisher(kafka_settings)
    worker = audit_worker(
        make_consumer(kafka_settings, unique("audit"), "audit"), pub, kafka_settings, MemoryAppStore()
    )
    assert run_worker(worker, 1) == ["dlt"]
    [dead] = drain(kafka_settings, kafka_settings.topic_query_executed_dlt, 1)
    meta = header_map(dead.headers())
    assert dead.value() == b"{oops" and meta["dlt-error-class"] == "SchemaError"
    assert meta["dlt-original-topic"] == kafka_settings.topic_query_executed


def test_feedback_worker_validates_sql(kafka_settings):
    pub = publisher(kafka_settings)
    pub.publish(kafka_settings.topic_feedback, "alice", "sql.feedback.submitted", feedback_event())
    pub.publish(
        kafka_settings.topic_feedback,
        "alice",
        "sql.feedback.submitted",
        feedback_event(event_id="9" * 32, rating="down", corrected_sql="DELETE FROM orders"),
    )
    store = MemoryAppStore()
    worker = feedback_worker(make_consumer(kafka_settings, unique("fb"), "feedback"), pub, kafka_settings, store, GUARD)
    assert run_worker(worker, 2) == ["ok", "ok"]
    assert sorted(c.status for c in store.candidates(None)) == ["pending", "rejected"]


def test_end_to_end_api_audit_through_kafka(kafka_settings, pg_settings):
    settings = replace(
        pg_settings,
        kafka_bootstrap_servers=kafka_settings.kafka_bootstrap_servers,
        topic_prefix=kafka_settings.topic_prefix,
    )
    rt = Runtime.build(settings, cache=MemoryCache())
    try:
        assert rt.events.backend == "kafka"
        user = unique("e2e")
        result = rt.agent.ask("How many stores are there?", user_id=user)
        assert result.status == "answered"
        assert rt.store.history(user) == []  # nothing is written until the worker consumes the event
        worker = audit_worker(
            make_consumer(settings, unique("audit"), "audit"), publisher(settings), settings, rt.store
        )
        outcomes = run_worker(worker, 1)
        assert outcomes == ["ok"]
        assert rt.store.history(user)[0].query_id == result.query_id
    finally:
        rt.close()
