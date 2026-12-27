# Unit tests for the event pipeline with fake Kafka clients: outbox payloads against the
# JSON Schema, record encoding, the relay's ordering and failure handling, the in-process
# projection, and the statement consumer's dedupe, retries, dead letters and commits.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json

import pytest

from ledger.config import Settings
from ledger.consumer import ConsumerStopped, StatementConsumer, backoff_ms
from ledger.events.codec import H_SCHEMA_VERSION, PoisonMessage, decode
from ledger.events.kafka import PublishError, SyncPublisher, consumer_config, producer_config, topic_specs
from ledger.events.schemas import registry
from ledger.relay import KafkaOutboxPublisher, OutboxRelay
from tests.kafka_fakes import PARTITION_EOF, FakeConsumer, FakeKafkaError, FakeMessage, FakeProducer

SETTINGS = Settings(kafka_bootstrap_servers="broker:9092", max_attempts=3, retry_backoff_ms=1)


def _events(api):
    p = api.payment(5_000, capture=True)
    api.post(f"/v1/payments/{p['id']}/refunds", {"amount": 1_000, "reason": "r"})
    return p, [r for r in api.runtime.store.outbox]


def as_messages(producer: FakeProducer, topic: str) -> list[FakeMessage]:
    return producer.on(topic)


def test_outbox_rows_match_the_schema_and_carry_headers(api, merchant):
    p, rows = _events(api)
    assert [r.event_type for r in rows] == [
        "payment.created",
        "payment.authorized",
        "payment.captured",
        "payment.partially_refunded",
    ]
    for row in rows:
        registry().validate("payment-event", 1, row.payload)
        assert row.key == p["id"] and row.topic == "ledger-py.payment-events.v1"
        assert row.headers["schema-version"] == "1" and row.headers["correlation-id"] == p["id"]
    captured = rows[2].payload
    assert captured["fee"] == 175 and captured["captured_amount"] == 5_000
    assert [r.payload["sequence"] for r in rows] == [1, 2, 3, 4]


def test_relay_publishes_in_order_and_marks_rows(api, merchant):
    _, rows = _events(api)
    producer = FakeProducer()
    relay = OutboxRelay(api.runtime.store, KafkaOutboxPublisher(SyncPublisher(producer, 1.0)), api.runtime.metrics)
    assert relay.drain() == len(rows)
    sent = producer.on("ledger-py.payment-events.v1")
    assert [json.loads(m.value())["event_type"] for m in sent] == [r.event_type for r in rows]
    assert len({m.partition() for m in sent}) == 1  # one key, one partition, kept in order
    assert api.runtime.store.outbox_pending() == 0
    assert relay.drain() == 0  # nothing is sent twice


def test_relay_stops_at_a_failed_publish_and_retries(api, merchant):
    _, rows = _events(api)
    producer = FakeProducer(mode="down")
    relay = OutboxRelay(api.runtime.store, KafkaOutboxPublisher(SyncPublisher(producer, 0.2)), api.runtime.metrics)
    assert relay.run_once() == (0, 1)
    first = api.runtime.store.outbox[0]
    assert first.attempts == 1 and "PublishError" in first.last_error
    assert api.runtime.store.outbox_pending() == len(rows)
    producer.mode = "ok"
    assert relay.drain() == len(rows)
    assert api.runtime.metrics.total("ledger_outbox_publish_failures_total") == 1


def test_local_projection_dedupes_by_event_id(api, merchant):
    _events(api)
    assert api.runtime.relay.drain() == 4
    rows = api.runtime.service.statements("acme-books")
    assert rows == [
        {
            "merchant_id": "acme-books",
            "currency": "USD",
            "day": "2026-12-14",
            "events": 4,
            "payments_captured": 1,
            "captured_amount": 5_000,
            "fees": 175,
            "refunded_amount": 1_000,
            "settled_amount": 0,
            "net_payable": 3_825,
        }
    ]
    row = api.runtime.store.outbox[2]
    assert api.runtime.store.apply_statement_event("ledger-py.merchant-statements", row.event_id, row.payload) is False


def test_kafka_client_configs():
    p = producer_config(SETTINGS, "outbox-relay")
    assert p["acks"] == "all" and p["enable.idempotence"] is True and p["compression.type"] == "lz4"
    gzip = Settings(kafka_bootstrap_servers="b:9093", kafka_compression="gzip")  # Azure Event Hubs
    assert producer_config(gzip, "outbox-relay")["compression.type"] == "gzip"
    c = consumer_config(SETTINGS)
    assert c["enable.auto.commit"] is False and c["group.id"] == "ledger-py.merchant-statements"
    names = [t.name for t in topic_specs(SETTINGS)]
    assert names == ["ledger-py.payment-events.v1", "ledger-py.payment-events.v1.dlt"]


def test_sync_publisher_raises_when_the_broker_does_not_ack():
    with pytest.raises(PublishError):
        SyncPublisher(FakeProducer(mode="down"), 0.2).publish(to_record_fake())
    with pytest.raises(PublishError):
        SyncPublisher(FakeProducer(mode="buffer_full"), 0.2).publish(to_record_fake())


def to_record_fake():
    from ledger.events.codec import encode

    return encode("t", "k", {"a": 1}, {})


# ---- consumer -----------------------------------------------------------------------------------
class FlakyStore:
    """apply_statement_event fails ``failures`` times, then delegates to the memory store."""

    def __init__(self, store, failures=0, exc: Exception | None = None):
        self.store, self.failures, self.exc, self.calls = store, failures, exc, 0

    def apply_statement_event(self, group, event_id, payload):
        self.calls += 1
        if self.calls <= self.failures:
            raise self.exc or RuntimeError("transient")
        return self.store.apply_statement_event(group, event_id, payload)


def published_messages(api):
    _events(api)
    producer = FakeProducer()
    OutboxRelay(api.runtime.store, KafkaOutboxPublisher(SyncPublisher(producer, 1.0)), api.runtime.metrics).drain()
    return producer.on("ledger-py.payment-events.v1")


def make_consumer(api, messages, store=None, dlt=None):
    return StatementConsumer(
        SETTINGS,
        FakeConsumer(messages),
        dlt or FakeProducer(),
        store or api.runtime.store,
        sleep=lambda s: None,
        topic_partition=lambda t, p, o: (t, p, o),
    )


def test_consumer_applies_dedupes_and_commits_after_write(api, merchant):
    msgs = published_messages(api)
    worker = make_consumer(api, msgs + msgs[:2])  # the first two delivered twice
    worker.process_batch(msgs + msgs[:2])
    assert worker.stats.applied == 4 and worker.stats.duplicates == 2
    (commit,) = worker.consumer.commits
    assert commit == [("ledger-py.payment-events.v1", msgs[0].partition(), 4)]
    assert api.runtime.service.statements("acme-books")[0]["captured_amount"] == 5_000


def test_poison_goes_to_the_dlt_and_the_batch_still_commits(api, merchant):
    msgs = published_messages(api)
    bad_json = FakeMessage(msgs[0].topic(), 0, 99, b"k", b"not json", [(H_SCHEMA_VERSION, b"1")])
    wrong_key = FakeMessage(msgs[0].topic(), 0, 100, b"other-key", msgs[0].value(), msgs[0].headers())
    dlt = FakeProducer()
    worker = make_consumer(api, [], dlt=dlt)
    worker.process_batch([bad_json, wrong_key, msgs[0]])
    assert worker.stats.poison == 2 and worker.stats.dead_lettered == 2 and worker.stats.applied == 1
    dead = dlt.on("ledger-py.payment-events.v1.dlt")
    headers = dict((k, v) for k, v in dead[0].headers())
    assert headers["dlt-reason"] == b"poison" and headers["dlt-original-offset"] == b"99"
    assert worker.consumer.commits


@pytest.mark.parametrize(
    ("value", "version"),
    [(b'{"amount": ' + b"1" * 5_000 + b"}", b"1"), (b"[" * 100_000, b"1"), (b"{}", "\u00b2".encode())],
    ids=["5000-digits", "deep-nesting", "superscript-version"],
)
def test_records_that_break_the_decoder_are_poison(api, value, version):
    worker = make_consumer(api, [])
    worker.process_batch([FakeMessage("t", 0, 5, b"k", value, [(H_SCHEMA_VERSION, version)])])
    assert worker.stats.poison == 1 and worker.stats.dead_lettered == 1
    assert worker.consumer.commits == [[("t", 0, 6)]]


@pytest.mark.parametrize("refused_by", ["client", "broker"])
def test_a_record_too_large_for_the_dlt_is_dead_lettered_without_its_value(api, refused_by):
    dlt = FakeProducer(max_bytes=1_000, refused_by=refused_by)
    worker = make_consumer(api, [], dlt=dlt)
    worker.process_batch([FakeMessage("t", 0, 5, b"k", b"x" * 2_000, [(H_SCHEMA_VERSION, b"1"), ("big", b"y")])])
    (dead,) = dlt.on("ledger-py.payment-events.v1.dlt")
    headers = dict(dead.headers())
    assert dead.value() == b"" and headers["dlt-value-omitted"] == b"2000 bytes"
    assert headers["dlt-original-offset"] == b"5" and "big" not in headers
    assert worker.stats.dead_lettered == 1 and worker.consumer.commits


def test_transient_failures_are_retried(api, merchant):
    msgs = published_messages(api)
    store = FlakyStore(api.runtime.store, failures=2)
    worker = make_consumer(api, [], store=store)
    worker.process_batch(msgs[:1])
    assert worker.stats.retries == 2 and worker.stats.applied == 1 and worker.stats.dead_lettered == 0


def test_persistent_failure_is_dead_lettered_after_max_attempts(api, merchant):
    msgs = published_messages(api)
    store = FlakyStore(api.runtime.store, failures=99, exc=ValueError("bad row"))
    dlt = FakeProducer()
    worker = make_consumer(api, [], store=store, dlt=dlt)
    worker.process_batch(msgs[:1])
    assert store.calls == 3 and worker.stats.dead_lettered == 1
    headers = dict(dlt.on("ledger-py.payment-events.v1.dlt")[0].headers())
    assert headers["dlt-reason"] == b"retries-exhausted" and headers["dlt-attempts"] == b"3"


def test_database_outage_stops_without_committing(api, merchant):
    msgs = published_messages(api)
    worker = make_consumer(api, [], store=FlakyStore(api.runtime.store, failures=99, exc=ConnectionError("down")))
    with pytest.raises(ConsumerStopped):
        worker.process_batch(msgs[:1])
    assert worker.consumer.commits == [] and worker.stats.dead_lettered == 0


def test_dlt_outage_stops_without_committing(api, merchant):
    worker = make_consumer(api, [], dlt=FakeProducer(mode="down"))
    worker.dlt.timeout_s = 0.2
    with pytest.raises(ConsumerStopped):
        worker.process_batch([FakeMessage("t", 0, 1, b"k", b"x", [(H_SCHEMA_VERSION, b"1")])])
    assert worker.consumer.commits == []


def test_partition_eof_is_ignored_and_fatal_errors_stop(api):
    worker = make_consumer(api, [])
    eof = FakeMessage("t", 0, 0, None, None, error=FakeKafkaError(PARTITION_EOF))
    assert worker.process_batch([eof]) is False
    with pytest.raises(ConsumerStopped):
        worker.process_batch([FakeMessage("t", 0, 0, None, None, error=FakeKafkaError(-1, "x", fatal=True))])


def test_run_loop_stops_when_idle(api, merchant):
    msgs = published_messages(api)
    worker = make_consumer(api, msgs)
    stats = worker.run(idle_timeout_s=1.0)
    assert stats.applied == 4 and worker.consumer.closed


def test_backoff_doubles_and_caps():
    assert [backoff_ms(n, 200, 1000) for n in (1, 2, 3, 4)] == [200, 400, 800, 1000]


def test_decode_rejects_unknown_version(api, merchant):
    msg = published_messages(api)[0]
    headers = [(k, b"9" if k == H_SCHEMA_VERSION else v) for k, v in msg.headers()]
    with pytest.raises(PoisonMessage):
        decode(FakeMessage(msg.topic(), 0, 0, msg.key(), msg.value(), headers))
