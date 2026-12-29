# Unit tests for the Kafka side without a broker: event construction and JSON Schema validation,
# the outbox relay (rows marked only after delivery), the statistics consumer's idempotency,
# retries with backoff and dead-lettering, and the client configurations.
#
# Author: Animesh Kumar Dubey

import json

import jsonschema
import psycopg
import pytest
from confluent_kafka import KafkaError, KafkaException
from psycopg_pool import PoolTimeout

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
    is_outage,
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
        self.msgs, self.commits, self.closed, self.calls = list(msgs), [], False, []

    def subscribe(self, topics):
        self.topics = topics

    def poll(self, _t):
        return self.msgs.pop(0) if self.msgs else None

    def commit(self, message=None, asynchronous=True):
        self.commits.append(message.offset())

    def assignment(self):
        return ["partition 0"]

    def pause(self, partitions):
        self.calls.append("pause")

    def resume(self, partitions):
        self.calls.append("resume")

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


class Flaky(MemoryStore):
    """Fails the given number of statistics writes, then works."""

    def __init__(self, failures, error=None):
        super().__init__()
        self.failures, self.error = failures, error or psycopg.DataError("value the table refuses")

    def apply_answer_event(self, event_id, payload):
        if self.failures:
            self.failures -= 1
            raise self.error
        return super().apply_answer_event(event_id, payload)


def test_consumer_retries_with_backoff_then_dead_letters():
    _, _, payload, _ = answer_event("t", _audit(refused=True))
    sleeps = []
    ok = StatsConsumer(K, Flaky(2), consumer=FakeConsumer([]), dlt_producer=FakeProducer(), sleep=sleeps.append)
    assert ok.handle(FakeMsg(payload)) == "applied" and sleeps == [0.1, 0.2]
    dlt = FakeProducer()
    bad = StatsConsumer(K, Flaky(5), consumer=FakeConsumer([]), dlt_producer=dlt, sleep=lambda s: None)
    assert bad.handle(FakeMsg(payload)) == "dead_lettered"
    assert dlt.records[0][3]["dlt.attempts"] == b"3"
    assert backoff_ms(1, 100, 300) == 100 and backoff_ms(3, 100, 300) == 300


@pytest.mark.parametrize("error", [psycopg.OperationalError("db down"), PoolTimeout("no connection"),
                                   psycopg.errors.AdminShutdown("shutdown"), ConnectionError("refused")])
def test_a_database_outage_is_waited_out_without_losing_the_event(error):
    payload = answer_event("t", _audit())[2]
    waits, dlt, consumer = [], FakeProducer(), FakeConsumer([FakeMsg(payload, 7)])
    c = StatsConsumer(K, Flaky(8, error), consumer=consumer, dlt_producer=dlt, sleep=waits.append)
    stats = c.run(max_records=1)
    assert stats["applied"] == 1 and stats["dead_lettered"] == 0 and dlt.records == [] and consumer.commits == [7]
    assert waits == [0.1, 0.2] + [0.3] * 6  # the back-off grows to its cap and stays there
    # the partitions are paused while it waits, so that polling keeps the group membership
    assert consumer.calls == ["pause"] * 8 + ["resume"]


def test_a_stop_request_ends_the_wait_without_a_commit():
    payload = answer_event("t", _audit())[2]
    consumer, dlt, waits = FakeConsumer([FakeMsg(payload)]), FakeProducer(), []
    c = StatsConsumer(K, Flaky(10**9, psycopg.OperationalError("db down")), consumer=consumer, dlt_producer=dlt,
                      sleep=waits.append)
    stats = c.run(stop=lambda: len(waits) >= 5)
    assert stats["applied"] == 0 and consumer.commits == [] and dlt.records == [] and consumer.closed


def test_a_record_handed_out_during_the_wait_is_handled_afterwards():
    first, second = answer_event("t", _audit())[2], answer_event("t", _audit("c" * 32))[2]
    consumer = FakeConsumer([FakeMsg(first, 1), FakeMsg(second, 2)])
    c = StatsConsumer(K, Flaky(2, psycopg.OperationalError("db down")), consumer=consumer,
                      dlt_producer=FakeProducer(), sleep=lambda s: None)
    assert c.run(max_records=2)["applied"] == 2 and consumer.commits == [1, 2]


def test_outages_are_told_from_refused_records():
    e = psycopg.errors
    for exc in (e.ConnectionFailure(), e.DeadlockDetected(), e.TooManyConnections(), e.ReadOnlySqlTransaction(),
                e.UndefinedTable(), psycopg.InterfaceError("closed"), TimeoutError()):
        assert is_outage(exc), exc
    for exc in (e.UntranslatableCharacter(), e.NumericValueOutOfRange(), e.CheckViolation(), e.ProgramLimitExceeded(),
                psycopg.DataError("NUL"), ValueError("x"), KeyError("doc_id")):
        assert not is_outage(exc), exc


def test_a_failed_dead_letter_write_is_never_committed():
    # the broker refuses the record: it leaves the producer's queue all the same, so flush() is 0
    consumer = FakeConsumer([FakeMsg(b"not json")])
    c = StatsConsumer(K, MemoryStore(), consumer=consumer, dlt_producer=FakeProducer(fail="TOPIC_AUTHORIZATION_FAILED"))
    with pytest.raises(PublishError, match="TOPIC_AUTHORIZATION_FAILED"):
        c.run(max_records=1)
    assert consumer.commits == [] and c.stats["dead_lettered"] == 0 and consumer.closed


@pytest.mark.parametrize("at_once", [True, False])  # refused by the producer itself or by the broker
def test_a_record_too_large_for_the_dead_letters_does_not_block_the_partition(at_once):
    error = KafkaError(KafkaError.MSG_SIZE_TOO_LARGE)

    class Limited(FakeProducer):
        def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
            too_large = len(value or b"") > 1000
            if too_large and at_once:
                raise KafkaException(error)
            self.fail = error if too_large else None
            super().produce(topic, key, value, headers, on_delivery)

    consumer, dlt = FakeConsumer([FakeMsg(b"x" * 1001, 3)]), Limited()
    c = StatsConsumer(K, MemoryStore(), consumer=consumer, dlt_producer=dlt)
    assert c.run(max_records=1)["dead_lettered"] == 1 and consumer.commits == [3]
    _, _, value, headers = dlt.records[-1]
    assert value is None and headers["dlt.source"].endswith(b"/3") and "dlt.truncated" in headers


@pytest.mark.parametrize("value", [b"[1]", b"null", b"\xff\xfe", b'{"event_type": "\\ud800"}', b"[" * 100_000])
def test_records_of_any_shape_go_to_the_dead_letters(value):
    dlt = FakeProducer()
    c = StatsConsumer(K, MemoryStore(), consumer=FakeConsumer([]), dlt_producer=dlt)
    assert c.handle(FakeMsg(value)) == "dead_lettered" and dlt.records[0][2] == value


def test_events_are_checked_when_they_are_built(assistant):
    with pytest.raises(jsonschema.ValidationError):
        answer_event("t", _audit() | {"mode": "psychic"})
    with pytest.raises(jsonschema.ValidationError):
        corpus_event("t", assistant.docs[0], "deleted")


def test_relay_waits_for_the_database_and_raises_other_errors(monkeypatch):
    relay = OutboxRelay(MemoryStore(keep_outbox=True), KafkaPublisher(K, producer=FakeProducer()))
    errors = [psycopg.OperationalError("db down"), ValueError("a bug")]

    def fetch(_limit):
        raise errors.pop(0)

    relay.store.fetch_outbox = fetch
    monkeypatch.setattr("regrag.events.time.sleep", lambda s: None)
    with pytest.raises(ValueError, match="a bug"):
        relay.run()
    assert errors == []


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
    assert producer_config(KafkaSettings(compression="gzip"))["compression.type"] == "gzip"  # Azure Event Hubs
    c = consumer_config(K)
    assert c["enable.auto.commit"] is False and c["group.id"] == "regrag-py-doc-stats"
    assert K.topics == ("regrag-py.answers.v1", "regrag-py.answers.v1.dlt", "regrag-py.corpus.v1")
