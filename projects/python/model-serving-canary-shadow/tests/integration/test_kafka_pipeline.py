# Author: Animesh Kumar Dubey

"""prediction.logged through a real Kafka broker into the Postgres log, dead letters,
redelivery, and release events. Two gateway instances share Redis and Postgres."""

from __future__ import annotations

import time
import uuid
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from app.comparison import PredictionRecord
from app.events import MODEL_PROMOTED, PREDICTION_LOGGED
from app.events.codec import decode, encode
from app.events.kafka import TopicSpec, ensure_topics, make_consumer, make_producer
from app.events.sink import prediction_payload
from app.log_consumer import PredictionLogConsumer, describe_dead_letter
from app.main import create_app
from app.pg_log import PostgresPredictionLog
from tests.conftest import INTEGRATION_ENV, MODEL_NAME

pytestmark = [pytest.mark.kafka, pytest.mark.postgres]


@pytest.fixture
def kafka_settings(make_settings):
    from confluent_kafka.admin import AdminClient

    run = uuid.uuid4().hex[:8]
    settings = make_settings(
        "kafka-tests",
        kafka_bootstrap_servers=INTEGRATION_ENV["KAFKA_BOOTSTRAP_SERVERS"],
        topic_predictions=f"msg-test-{run}.predictions",
        topic_predictions_dlq=f"msg-test-{run}.predictions.dlq",
        topic_releases=f"msg-test-{run}.releases",
        log_consumer_group=f"msg-test-{run}-log-writer",
        log_consumer_batch=50,
        retry_backoff_ms=50,
        publish_timeout_s=10,
    )
    ensure_topics(settings, [TopicSpec(settings.topic_predictions, 3, {}),
                             TopicSpec(settings.topic_predictions_dlq, 1, {}),
                             TopicSpec(settings.topic_releases, 1, {})])
    yield settings
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    futures = admin.delete_topics([settings.topic_predictions, settings.topic_predictions_dlq,
                                   settings.topic_releases], operation_timeout=10)
    for future in futures.values():
        future.result(timeout=15)
    groups = [settings.log_consumer_group, f"{settings.log_consumer_group}-replay"]
    for future in admin.delete_consumer_groups(groups, request_timeout=10).values():
        try:
            future.result(timeout=15)
        except Exception:  # noqa: BLE001 - a group that never committed does not exist
            pass


def _consume_into_postgres(settings, pg_pool, group=None, idle_s=4.0, max_messages=None):
    if group:
        settings = replace(settings, log_consumer_group=group)
    worker = PredictionLogConsumer(settings, make_consumer(settings),
                                   make_producer(settings, "log-consumer"),
                                   PostgresPredictionLog(pg_pool))
    return worker.run(max_messages=max_messages, idle_timeout_s=idle_s, stats_interval_s=60)


def _read_topic(settings, topic, expected, timeout_s=20.0):
    from confluent_kafka import Consumer

    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap_servers,
                         "group.id": f"reader-{uuid.uuid4().hex[:8]}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([topic])
    out = []
    deadline = time.monotonic() + timeout_s
    try:
        while len(out) < expected and time.monotonic() < deadline:
            msg = consumer.poll(0.5)
            if msg is not None and msg.error() is None:
                out.append(msg)
    finally:
        consumer.close()
    return out


@pytest.mark.redis
def test_shadow_traffic_from_two_gateways_flows_through_kafka_into_postgres(
    kafka_settings, pg_url, pg_pool, pg_registry, redis_prefix, admin_headers, rows
):
    clients = []
    for replica in ("gw-a", "gw-b"):
        settings = replace(kafka_settings, replica_id=replica, database_url=pg_url,
                           redis_url=INTEGRATION_ENV["REDIS_URL"], redis_key_prefix=redis_prefix)
        assert settings.prediction_transport == "kafka"
        clients.append(TestClient(create_app(settings)))
    a, b = clients
    try:
        assert b.app.state.service.store.wait_subscribed()
        assert a.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
                      headers=admin_headers).status_code == 200
        deadline = time.monotonic() + 3
        while b.get("/health").json()["candidate_version"] != "v2":
            assert time.monotonic() < deadline
            time.sleep(0.02)

        for i in range(40):
            client = clients[i % 2]
            assert client.post("/predict", json={"features": rows[i % len(rows)],
                                                 "request_id": f"k-{i}"}).status_code == 200
        for client in clients:  # graceful flush of the async producers
            assert client.app.state.service.mirrors.wait(20)
            assert client.app.state.service.events.publisher.producer.flush(10) == 0
            stats = client.app.state.service.events.stats()
            assert stats["enqueued"] == 40 and stats["dropped_buffer_full"] == 0

        # Nothing is in Postgres until the consumer group writes it.
        assert a.get("/admin/compare", headers=admin_headers).json()["paired_samples"] == 0
        stats = _consume_into_postgres(kafka_settings, pg_pool, max_messages=80)
        assert (stats.consumed, stats.inserted, stats.poison) == (80, 80, 0)
        assert stats.committed_batches >= 1

        with pg_pool.connection() as conn:
            callers = conn.execute("SELECT DISTINCT caller_id FROM prediction_log").fetchall()
        assert {c for c, in callers} == {f"k-{i}" for i in range(40)}  # by the record's header

        report = b.get("/admin/compare", headers=admin_headers).json()
        assert report["paired_samples"] == 40
        assert report["versions"]["v2"]["mirrored"] == 40
        assert report["promotion_gates"]["passed"] is True

        # Promote on B: both replicas switch, and model.promoted is on the releases topic.
        assert b.post("/admin/promote", headers=admin_headers).status_code == 200
        b.app.state.service.events.publisher.producer.flush(10)
        deadline = time.monotonic() + 3
        while a.get("/health").json()["production_version"] != "v2":
            assert time.monotonic() < deadline
            time.sleep(0.02)
        released = _read_topic(kafka_settings, kafka_settings.topic_releases, 1)
        assert len(released) == 1
        event = decode(released[0], MODEL_PROMOTED, key_field="model_name")
        assert (event.payload["from_version"], event.payload["to_version"]) == ("v1", "v2")
        assert event.payload["evidence"]["paired_samples"] == 40
        assert event.payload["replica"] == "gw-b"
    finally:
        for client in clients:
            client.app.state.service.close()


def _record(i: int, window: str = "w1") -> PredictionRecord:
    return PredictionRecord(request_id=f"req-{i}", version="v1", role="served",
                            route="production", prediction=1, probability=0.9,
                            latency_ms=1.5, window_id=window, model_name=MODEL_NAME,
                            replica="tests")


def test_poison_and_rejected_records_go_to_the_dead_letter_topic(kafka_settings, pg_pool):
    s = kafka_settings
    producer = make_producer(s, "tests")
    good = [encode(PREDICTION_LOGGED, s.topic_predictions, f"req-{i}",
                   prediction_payload(_record(i))) for i in range(5)]
    huge = prediction_payload(_record(99)) | {"prediction": 2**40}  # schema ok, integer overflow
    rejected = encode(PREDICTION_LOGGED, s.topic_predictions, "req-99", huge)
    for rec in good + [rejected]:
        producer.produce(rec.topic, value=rec.value, key=rec.key, headers=rec.headers)
    producer.produce(s.topic_predictions, value=b"not json", key=b"req-x",
                     headers=[("event-type", b"prediction.logged"), ("schema-version", b"1")])
    producer.produce(s.topic_predictions, value=good[0].value, key=b"wrong-key",
                     headers=good[0].headers)
    assert producer.flush(10) == 0

    stats = _consume_into_postgres(s, pg_pool)
    assert stats.consumed == 8
    assert (stats.inserted, stats.poison, stats.rejected_by_database, stats.dead_lettered) == (
        5, 2, 1, 3)
    assert PostgresPredictionLog(pg_pool).count(MODEL_NAME, "w1") == 5

    dead = [describe_dead_letter(m) for m in _read_topic(s, s.topic_predictions_dlq, 3)]
    assert sorted(d["headers"]["dlq-reason"] for d in dead) == [
        "poison", "poison", "rejected-by-database"]
    for d in dead:
        h = d["headers"]
        assert h["dlq-original-topic"] == s.topic_predictions
        assert h["dlq-consumer-group"] == s.log_consumer_group
        assert h["event-type"] == "prediction.logged"  # original headers kept
    overflow = next(d for d in dead if d["headers"]["dlq-reason"] == "rejected-by-database")
    assert overflow["key"] == "req-99"
    assert overflow["headers"]["dlq-error-type"] == "NumericValueOutOfRange"

    # Offsets were committed: the same group finds nothing new...
    again = _consume_into_postgres(s, pg_pool, idle_s=3.0)
    assert again.consumed == 0
    # ...and a new group re-reading every record changes nothing in Postgres.
    replay = _consume_into_postgres(s, pg_pool, group=f"{s.log_consumer_group}-replay")
    assert (replay.consumed, replay.inserted, replay.duplicates) == (8, 0, 5)
    assert PostgresPredictionLog(pg_pool).count(MODEL_NAME, "w1") == 5
