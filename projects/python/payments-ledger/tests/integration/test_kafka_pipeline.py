# Integration tests for the event pipeline on the real Kafka and Postgres: the outbox relay
# publishes keyed events, the statement consumer builds the projection and commits, a
# redelivered event is not counted twice, and a poison record lands on the DLT.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import time

import pytest
from fastapi.testclient import TestClient

from ledger.api import build_runtime, create_app
from ledger.consumer import StatementConsumer
from ledger.events.kafka import ensure_topics, make_consumer, make_producer
from ledger.store.postgres import PostgresStore
from tests.conftest import INTEGRATION_ENV, Api
from tests.integration.conftest import pg_settings

pytestmark = [pytest.mark.integration, pytest.mark.postgres, pytest.mark.kafka]


def kafka_api(pg_url, prefix):
    settings = pg_settings(
        pg_url,
        kafka_bootstrap_servers=INTEGRATION_ENV["KAFKA_BOOTSTRAP_SERVERS"],
        kafka_topic_prefix=prefix,
        kafka_partitions=3,
        max_attempts=3,
        retry_backoff_ms=10,
    )
    ensure_topics(settings)
    rt = build_runtime(settings, store=PostgresStore.connect(settings))
    return Api(TestClient(create_app(rt, start_relay=False)), rt), settings


def consume_all(settings, store, expected, timeout_s=40.0):
    worker = StatementConsumer(settings, make_consumer(settings), make_producer(settings, "dlt"), store)
    deadline = time.monotonic() + timeout_s
    worker.consumer.subscribe([settings.topic_payment_events])
    try:
        while worker.stats.consumed < expected and time.monotonic() < deadline:
            msgs = worker.consumer.consume(num_messages=100, timeout=1.0)
            if msgs:
                worker.process_batch(msgs)
    finally:
        worker.close()
    return worker.stats


def read_topic(settings, topic, expected, timeout_s=30.0):
    from confluent_kafka import Consumer

    c = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": f"{topic}-reader",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    c.subscribe([topic])
    out, deadline = [], time.monotonic() + timeout_s
    try:
        while len(out) < expected and time.monotonic() < deadline:
            msg = c.poll(1.0)
            if msg is not None and msg.error() is None:
                out.append(msg)
    finally:
        c.close()
    return out


def test_outbox_to_kafka_to_statements(pg_url, kafka_prefix):
    api, settings = kafka_api(pg_url, kafka_prefix)
    try:
        api.merchant()
        p1 = api.payment(10_000, capture=True)
        api.post(f"/v1/payments/{p1['id']}/refunds", {"amount": 2_000, "reason": "r"})
        p2 = api.payment(5_000, "EUR")
        api.post(f"/v1/payments/{p2['id']}/void")
        assert api.runtime.store.outbox_pending() == 7
        assert api.runtime.relay.drain() == 7
        assert api.runtime.store.outbox_pending() == 0

        events = read_topic(settings, settings.topic_payment_events, 7)
        assert len(events) == 7
        by_key: dict[bytes, list] = {}
        for m in events:
            by_key.setdefault(m.key(), []).append(m)
            assert dict(m.headers())["schema-version"] == b"1"
        for msgs in by_key.values():
            assert len({m.partition() for m in msgs}) == 1  # one payment, one partition
            seq = [json.loads(m.value())["sequence"] for m in sorted(msgs, key=lambda m: m.offset())]
            assert seq == sorted(seq)

        stats = consume_all(settings, api.runtime.store, 7)
        assert stats.applied == 7 and stats.committed_batches >= 1
        usd = [r for r in api.runtime.service.statements("acme-books") if r["currency"] == "USD"][0]
        assert (usd["captured_amount"], usd["fees"], usd["refunded_amount"]) == (10_000, 320, 2_000)
        assert usd["net_payable"] == 7_680

        # Crash between the broker's ack and marking the rows: the relay sends them again.
        with api.runtime.store.pool.connection() as conn:
            conn.execute("UPDATE outbox SET published_at = NULL")
        assert api.runtime.relay.drain() == 7
        again = consume_all(settings, api.runtime.store, 7)
        assert again.applied == 0 and again.duplicates == 7  # same group, new offsets, deduped by event id
        usd_after = [r for r in api.runtime.service.statements("acme-books") if r["currency"] == "USD"][0]
        assert usd_after == usd
    finally:
        api.runtime.close()


def test_poison_record_goes_to_the_dlt(pg_url, kafka_prefix):
    api, settings = kafka_api(pg_url, kafka_prefix)
    try:
        producer = make_producer(settings, "test")
        producer.produce(
            settings.topic_payment_events, key=b"x", value=b"{not json", headers=[("schema-version", b"1")]
        )
        producer.flush(10)
        stats = consume_all(settings, api.runtime.store, 1)
        assert stats.poison == 1 and stats.dead_lettered == 1
        (dead,) = read_topic(settings, settings.topic_payment_events_dlt, 1)
        headers = dict(dead.headers())
        assert headers["dlt-reason"] == b"poison" and dead.value() == b"{not json"
    finally:
        api.runtime.close()
