# Author: Animesh Kumar Dubey

"""Event contracts and the consume -> write -> commit workers, against an in-memory broker."""

import json

import pytest

from sqlagent.config import Settings
from sqlagent.events.kafka import topic_specs
from sqlagent.events.memory import FakeConsumer, FakeProducer, InMemoryBroker
from sqlagent.events.publisher import EventPublisher, KafkaEvents, PublishError
from sqlagent.events.schemas import SchemaError, decode, encode, header_map, validate
from sqlagent.events.worker import audit_worker, backoff_ms, feedback_worker
from sqlagent.guard import SqlGuard
from sqlagent.semantic import load_semantic_layer
from sqlagent.store.memory import MemoryAppStore

SETTINGS = Settings.from_env({"KAFKA_RETRY_BACKOFF_MS": "1"})
GUARD = SqlGuard(load_semantic_layer())


def query_event(user="alice", **over):
    event = {
        "event_id": over.pop("event_id", "e" * 32),
        "event_type": "sql.query.executed",
        "occurred_at": "2026-01-01T00:00:00.000+00:00",
        "query_id": over.pop("query_id", "q" * 32),
        "user_id": user,
        "tenant": None,
        "question": "How many orders?",
        "status": "answered",
        "sql": "SELECT COUNT(*) FROM orders",
        "executed_sql": "SELECT COUNT(*) FROM warehouse.orders LIMIT 501",
        "tables": ["orders"],
        "guard_rules": [],
        "generator": "stand-in-rules",
        "is_stand_in": True,
        "prompt_version": "standin.v1",
        "latency_ms": 12.5,
        "row_count": 1,
        "repairs": 0,
        "cache_hit": False,
        "plan_cost": 10.0,
        "data_version": "abc",
        "error": None,
    }
    event.update(over)
    return event


def feedback_event(rating="up", **over):
    event = {
        "event_id": over.pop("event_id", "f" * 32),
        "event_type": "sql.feedback.submitted",
        "occurred_at": "2026-01-01T00:00:00.000+00:00",
        "query_id": "q" * 32,
        "user_id": "alice",
        "tenant": None,
        "rating": rating,
        "question": "How many orders?",
        "sql": "SELECT COUNT(*) FROM orders",
        "corrected_sql": None,
        "comment": None,
    }
    event.update(over)
    return event


@pytest.fixture
def broker():
    return InMemoryBroker()


def publisher(broker, fail=False):
    return EventPublisher(FakeProducer(broker, fail=fail), "test", timeout_s=0.5)


def test_schemas_validate_and_reject():
    validate("sql.query.executed", query_event())
    validate("sql.feedback.submitted", feedback_event())
    with pytest.raises(SchemaError):
        validate("sql.query.executed", query_event(status="hacked"))
    with pytest.raises(SchemaError):
        validate("sql.feedback.submitted", feedback_event(extra_field=1))


def test_encode_decode_round_trip_with_headers():
    value, headers = encode("sql.query.executed", query_event(), producer="texttosql-api", correlation_id="c1")
    meta = header_map(headers)
    assert meta["event-type"] == "sql.query.executed" and meta["correlation-id"] == "c1"
    assert decode("sql.query.executed", value, headers)["user_id"] == "alice"
    with pytest.raises(SchemaError):
        decode("sql.feedback.submitted", value, headers)
    with pytest.raises(SchemaError):
        decode("sql.query.executed", b"not json", [])


def test_topics_and_keys():
    names = {t.name: t.partitions for t in topic_specs(SETTINGS)}
    assert names == {
        "sql.query.executed": 3,
        "sql.query.executed.dlt": 1,
        "sql.feedback.submitted": 3,
        "sql.feedback.submitted.dlt": 1,
    }
    broker = InMemoryBroker()
    events = KafkaEvents(publisher(broker), SETTINGS)
    events.query_executed(query_event(user="bob"))
    [msg] = broker.messages("sql.query.executed")
    assert msg.key() == b"bob"


def test_publish_failure_raises(broker):
    with pytest.raises(PublishError):
        publisher(broker, fail=True).publish("sql.query.executed", "alice", "sql.query.executed", query_event())


def test_audit_worker_writes_commits_and_skips_replays(broker):
    store = MemoryAppStore()
    pub = publisher(broker)
    pub.publish("sql.query.executed", "alice", "sql.query.executed", query_event())
    pub.publish("sql.query.executed", "alice", "sql.query.executed", query_event())  # redelivery
    consumer = FakeConsumer(broker, "sql-audit")
    worker = audit_worker(consumer, pub, SETTINGS, store)
    worker.start()
    assert [worker.poll_once(0), worker.poll_once(0), worker.poll_once(0)] == ["ok", "duplicate", None]
    assert len(store.history("alice")) == 1
    assert worker.stats.committed == 2 and consumer.lag() == 0


def test_poison_message_goes_to_the_dead_letter_topic(broker):
    broker.append("sql.query.executed", b"alice", b"{not json", [("event-type", b"sql.query.executed")])
    worker = audit_worker(FakeConsumer(broker, "g"), publisher(broker), SETTINGS, MemoryAppStore())
    worker.start()
    assert worker.poll_once(0) == "dlt"
    [dead] = broker.messages("sql.query.executed.dlt")
    meta = header_map(dead.headers())
    assert dead.value() == b"{not json" and meta["dlt-original-topic"] == "sql.query.executed"
    assert meta["dlt-error-class"] == "SchemaError" and worker.stats.committed == 1


def test_key_must_match_the_user(broker):
    value, headers = encode("sql.query.executed", query_event(user="alice"), producer="t")
    broker.append("sql.query.executed", b"mallory", value, headers)
    worker = audit_worker(FakeConsumer(broker, "g"), publisher(broker), SETTINGS, MemoryAppStore())
    worker.start()
    assert worker.poll_once(0) == "dlt"


class FlakyStore(MemoryAppStore):
    def __init__(self, failures):
        super().__init__()
        self.failures = failures

    def record_query(self, entry):
        if self.failures:
            self.failures -= 1
            raise ConnectionError("database unavailable")
        return super().record_query(entry)


def test_transient_failures_are_retried_then_dead_lettered(broker):
    pub = publisher(broker)
    pub.publish("sql.query.executed", "alice", "sql.query.executed", query_event())
    worker = audit_worker(FakeConsumer(broker, "g1"), pub, SETTINGS, FlakyStore(1), sleep=lambda s: None)
    worker.start()
    assert worker.poll_once(0) == "ok" and worker.stats.retried == 1
    worker = audit_worker(FakeConsumer(broker, "g2"), pub, SETTINGS, FlakyStore(99), sleep=lambda s: None)
    worker.start()
    assert worker.poll_once(0) == "dlt"
    assert header_map(broker.messages("sql.query.executed.dlt")[0].headers())["dlt-attempts"] == "3"


def test_feedback_worker_creates_pending_and_rejected_candidates(broker):
    store, pub = MemoryAppStore(), publisher(broker)
    pub.publish("sql.feedback.submitted", "alice", "sql.feedback.submitted", feedback_event())
    pub.publish(
        "sql.feedback.submitted",
        "alice",
        "sql.feedback.submitted",
        feedback_event(event_id="1" * 32, rating="down", corrected_sql="DROP TABLE orders"),
    )
    pub.publish(
        "sql.feedback.submitted",
        "alice",
        "sql.feedback.submitted",
        feedback_event(event_id="2" * 32, rating="down", sql=None),
    )
    worker = feedback_worker(FakeConsumer(broker, "fb"), pub, SETTINGS, store, GUARD)
    worker.start()
    assert [worker.poll_once(0) for _ in range(3)] == ["ok", "ok", "ok"]
    statuses = {c.source: c.status for c in store.candidates(None)}
    assert statuses == {"thumbs_up": "pending", "correction": "rejected"}


def test_backoff_is_capped():
    assert backoff_ms(1, 500, 8000) == 500
    assert backoff_ms(10, 500, 8000) == 8000


def test_direct_events_validate_before_applying(make_runtime):
    rt = make_runtime()
    with pytest.raises(SchemaError):
        rt.events.query_executed({"event_type": "sql.query.executed"})
    rt.events.query_executed(query_event(user="carol"))
    assert rt.store.history("carol")[0].question == "How many orders?"
    assert json.loads(json.dumps(rt.store.history("carol")[0].to_dict()))["user_id"] == "carol"
