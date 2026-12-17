# Unit tests for the Kafka side without a broker: event construction and JSON Schema validation,
# the outbox relay (rows marked only after delivery), the statistics consumer's idempotency,
# retries with backoff and dead-lettering, and the client configurations.
#
# Author: Animesh Kumar Dubey

import json

import jsonschema
import pytest

from regrag.config import KafkaSettings
from regrag.events import (
    KafkaPublisher,
    OutboxRelay,
    PublishError,
    StatsConsumer,
    answer_event,
    backoff_ms,
    consumer_config,
    corpus_event,
    producer_config,
    validate_event,
)
from regrag.store import MemoryStore

K = KafkaSettings(bootstrap_servers="broker:9092", max_attempts=3, retry_backoff_ms=100, retry_backoff_max_ms=300)


class FakeProducer:
    def __init__(self, fail: str | None = None, stuck: int = 0):
        self.records, self.fail, self.stuck = [], fail, stuck

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        self.records.append((topic, key, value, dict(headers or [])))
        if on_delivery:
            on_delivery(self.fail, None)

    def poll(self, _t):
        return 0

    def flush(self, _t=None):
        return self.stuck


class FakeMsg:
    def __init__(self, value, offset=0):
        self._value = value if isinstance(value, bytes) else json.dumps(value).encode()
        self._offset = offset

    def value(self):
        return self._value

    def key(self):
        return b"k"

    def headers(self):
        return [("event_type", b"answer.recorded")]

    def topic(self):
        return "regrag-py.answers.v1"

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def error(self):
        return None


class FakeConsumer:
    def __init__(self, msgs):
        self.msgs, self.commits, self.closed = list(msgs), [], False

    def subscribe(self, topics):
        self.topics = topics

    def poll(self, _t):
        return self.msgs.pop(0) if self.msgs else None

    def commit(self, message=None, asynchronous=True):
        self.commits.append(message.offset())

    def close(self):
        self.closed = True


def _audit(rid="a" * 32, refused=False):
    return {"request_id": rid, "created_at": "2026-12-17T10:00:00+00:00", "question_sha256": "b" * 64,
            "as_of": "2026-12-17", "mode": "hybrid", "refused": refused,
            "refusal_reason": "NO_EVIDENCE" if refused else None, "latency_ms": 2.5, "generator": "g",
            "corpus_version": "v", "citations": [] if refused else [
                {"doc_id": "kyc-cdd-policy", "chunk_id": "kyc-cdd-policy:3.1:3.2:1"}],
            "retrieved": [{"chunk_id": "kyc-cdd-policy:3.1:3.2:1"}]}


def test_answer_event_is_keyed_and_valid():
    topic, key, payload, headers = answer_event("regrag-py.answers.v1", _audit())
    assert key == "a" * 32 and payload["event_id"] == "answer:" + "a" * 32
    assert payload["top_doc_id"] == "kyc-cdd-policy" and payload["cited_doc_ids"] == ["kyc-cdd-policy"]
    assert headers["request_id"] == key
    validate_event(payload)
    assert "question" not in payload


def test_corpus_event_valid(assistant):
    doc = assistant.docs[0]
    _, key, payload, _ = corpus_event("regrag-py.corpus.v1", doc, "indexed")
    assert key == doc.doc_id
    validate_event(payload)


def test_schema_rejects_bad_events():
    _, _, payload, _ = answer_event("t", _audit())
    for bad in ({**payload, "refusal_reason": "MAYBE"}, {**payload, "extra": 1}, {"event_type": "nope"}):
        with pytest.raises(jsonschema.ValidationError):
            validate_event(bad)


def test_outbox_relay_marks_rows_after_delivery():
    store = MemoryStore(keep_outbox=True)
    store.record_answer(_audit(), answer_event("regrag-py.answers.v1", _audit()))
    store.record_answer(_audit("c" * 32), answer_event("regrag-py.answers.v1", _audit("c" * 32)))
    producer = FakeProducer()
    relay = OutboxRelay(store, KafkaPublisher(K, producer=producer))
    assert relay.run_once() == 2 and store.outbox_pending() == 0
    assert [r[1] for r in producer.records] == [b"a" * 32, b"c" * 32]
    assert relay.run_once() == 0


@pytest.mark.parametrize("producer", [FakeProducer(fail="broker down"), FakeProducer(stuck=1)])
def test_outbox_rows_stay_when_delivery_fails(producer):
    store = MemoryStore(keep_outbox=True)
    store.record_answer(_audit(), answer_event("t", _audit()))
    with pytest.raises(PublishError):
        OutboxRelay(store, KafkaPublisher(K, producer=producer)).run_once()
    assert store.outbox_pending() == 1


def test_memory_store_drops_events_without_a_relay():
    store = MemoryStore()
    store.record_answer(_audit(), answer_event("t", _audit()))
    assert store.outbox_pending() == 0 and store.get_audit("a" * 32)["mode"] == "hybrid"


def test_consumer_applies_once_and_commits_after_each_record():
    _, _, payload, _ = answer_event("t", _audit())
    store = MemoryStore()
    consumer = FakeConsumer([FakeMsg(payload, 0), FakeMsg(payload, 1), FakeMsg(b"{broken", 2)])
    dlt = FakeProducer()
    stats = StatsConsumer(K, store, consumer=consumer, dlt_producer=dlt, sleep=lambda s: None).run(max_records=3)
    assert stats["applied"] == 1 and stats["duplicates"] == 1 and stats["dead_lettered"] == 1
    assert consumer.commits == [0, 1, 2] and consumer.closed
    assert store.doc_stats() == [{"doc_id": "kyc-cdd-policy", "answers_citing": 1, "retrieved_top1": 1,
                                  "refusals_top1": 0}]
    topic, _, _, headers = dlt.records[0]
    assert topic == "regrag-py.answers.v1.dlt" and headers["dlt.reason"].startswith(b"invalid")


def test_consumer_retries_with_backoff_then_dead_letters():
    class Flaky(MemoryStore):
        def __init__(self, failures):
            super().__init__()
            self.failures = failures

        def apply_answer_event(self, event_id, payload):
            if self.failures:
                self.failures -= 1
                raise ConnectionError("db down")
            return super().apply_answer_event(event_id, payload)

    _, _, payload, _ = answer_event("t", _audit(refused=True))
    sleeps = []
    ok = StatsConsumer(K, Flaky(2), consumer=FakeConsumer([]), dlt_producer=FakeProducer(), sleep=sleeps.append)
    assert ok.handle(FakeMsg(payload)) == "applied" and sleeps == [0.1, 0.2]
    dlt = FakeProducer()
    bad = StatsConsumer(K, Flaky(5), consumer=FakeConsumer([]), dlt_producer=dlt, sleep=lambda s: None)
    assert bad.handle(FakeMsg(payload)) == "dead_lettered"
    assert dlt.records[0][3]["dlt.attempts"] == b"3"
    assert backoff_ms(1, 100, 300) == 100 and backoff_ms(3, 100, 300) == 300


def test_heartbeat_touches_its_file(tmp_path):
    from regrag.events import Heartbeat

    path = tmp_path / "beat"
    hb = Heartbeat(str(path), every_s=60)
    hb.beat()
    first = path.stat().st_mtime_ns
    hb.beat()  # within the interval: no second write
    assert path.exists() and path.stat().st_mtime_ns == first
    Heartbeat("").beat()  # no path configured: nothing happens


def test_client_configs():
    sasl = KafkaSettings(bootstrap_servers="b:9093", security_protocol="SASL_SSL", sasl_mechanism="SCRAM-SHA-512",
                         sasl_username="u", sasl_password="p", ssl_ca_location="/ca.pem")
    p = producer_config(sasl)
    assert p["enable.idempotence"] is True and p["acks"] == "all" and p["sasl.mechanism"] == "SCRAM-SHA-512"
    assert p["ssl.ca.location"] == "/ca.pem"
    c = consumer_config(K)
    assert c["enable.auto.commit"] is False and c["group.id"] == "regrag-py-doc-stats"
    assert K.topics == ("regrag-py.answers.v1", "regrag-py.answers.v1.dlt", "regrag-py.corpus.v1")
