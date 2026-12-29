# Author: Animesh Kumar Dubey

"""Kafka paths with fakes in place of confluent_kafka's Producer and Consumer: schemas and
record mapping, both publishers, the ingest worker (commit after success, redelivery,
retries, dead-letter, poison records), the 202 upload flow end to end on an in-memory
bus, question analytics and the client configuration."""

import json
import sqlite3
import time
import zlib
from dataclasses import replace
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient

from docqa.api import create_app
from docqa.blobs import BlobCorrupt, BlobMissing, BlobStore
from docqa.config import Settings
from docqa.embeddings import EmbeddingError
from docqa.events import INGESTED, QUESTION_ANSWERED, UPLOADED
from docqa.events.analytics import AnalyticsConsumer, question_hash
from docqa.events.clients import EventClients
from docqa.events.codec import OutgoingRecord, PoisonMessage, decode, encode, headers_to_dict
from docqa.events.kafka import PARTITION_EOF, consumer_config, producer_config
from docqa.events.memory import FakeKafkaError, FakeMessage, InMemoryBroker
from docqa.events.publishers import AsyncPublisher, PublishError, SyncPublisher
from docqa.events.schemas import SchemaError, SchemaRegistry
from docqa.events.worker import IngestWorker, WorkerStopped, backoff_ms
from docqa.ingest import content_hash
from docqa.service import DocQA
from tests.conftest import API_KEY, SAMPLE_DIR, OtherEmbedder, make_settings

HEADERS = {"X-API-Key": API_KEY}
PDF = SAMPLE_DIR / "it-security-policy.pdf"
CORRUPT_PDF = b"%PDF-1.4\n1 0 obj << /Type /Catalog >> broken beyond repair"


def kafka_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = {"ingest_mode": "kafka", "kafka_bootstrap_servers": "in-memory",
                "blob_dir": tmp_path / "blobs", "api_key": API_KEY, "retry_backoff_ms": 10}
    return make_settings(tmp_path, **{**defaults, **overrides})


class Bus:
    """An in-memory broker plus the API and worker wired to it, as two 'processes' that
    share only the SQLite file and the blob folder, like docker compose."""

    def __init__(self, tmp_path: Path, **overrides) -> None:
        self.settings = kafka_settings(tmp_path, **overrides)
        self.broker = InMemoryBroker()
        for topic in (self.settings.topic_uploaded, self.settings.topic_ingested,
                      self.settings.topic_questions):
            self.broker.create_topic(topic, 3)
        self.broker.create_topic(self.settings.topic_dead_letter, 1)
        self.analytics = AsyncPublisher(self.broker.producer(), start_thread=False)
        self.events = EventClients(self.settings, SyncPublisher(self.broker.producer(), 1.0),
                                   self.analytics)
        self.api_qa = DocQA(self.settings)
        self.client = TestClient(create_app(self.settings, self.api_qa, self.events))
        self.sleeps: list[float] = []
        self.blobs = BlobStore(self.settings.blob_dir)

    def worker(self, consumer=None) -> IngestWorker:
        return IngestWorker(self.settings, DocQA(self.settings),
                            consumer or self.broker.consumer(self.settings.ingest_group_id),
                            self.broker.producer(), sleep=self.sleeps.append)

    def drain(self, consumer=None) -> IngestWorker:
        worker = self.worker(consumer)
        worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
        return worker

    def upload(self, name: str, data: bytes):
        return self.client.post("/documents", files={"file": (name, data)}, headers=HEADERS)

    def records(self, topic: str):
        return self.broker.records(topic)

    def committed(self, partition_of: str) -> int | None:
        topic = self.settings.topic_uploaded
        partition = self.broker.partition_for(topic, partition_of.encode())
        return self.broker.committed(self.settings.ingest_group_id, topic, partition)


@pytest.fixture
def bus(tmp_path) -> Bus:
    return Bus(tmp_path)


def uploaded_record(settings: Settings, data: bytes, filename: str = "doc.pdf",
                    blobs: BlobStore | None = None):
    import hashlib

    sha = hashlib.sha256(data).hexdigest()
    if blobs is not None:
        blobs.put(data)
    return encode(UPLOADED, settings.topic_uploaded, sha[:16], {
        "event_id": "0" * 32, "occurred_at": "2026-12-16T10:00:00.000Z",
        "document_id": sha[:16], "sha256": sha, "filename": filename,
        "content_type": "application/pdf", "size_bytes": len(data),
    }, correlation_id="req-1")


def produce(broker: InMemoryBroker, record) -> None:
    producer = broker.producer()
    producer.produce(record.topic, value=record.value, key=record.key, headers=record.headers)
    producer.flush(1)


# schemas and record mapping ----------------------------------------------------------------

def test_committed_schemas_load_and_validate():
    schemas = SchemaRegistry()
    for event_type in (UPLOADED, INGESTED, QUESTION_ANSWERED):
        assert schemas.latest(event_type) == 1
    with pytest.raises(SchemaError, match="invalid at document_id"):
        schemas.validate(UPLOADED, 1, {"event_id": "0" * 32, "occurred_at": "2026-12-16T10:00:00Z",
                                       "document_id": "not-hex", "sha256": "a" * 64,
                                       "filename": "a.pdf", "content_type": "application/pdf",
                                       "size_bytes": 1})
    with pytest.raises(SchemaError, match="no schema"):
        schemas.validate(UPLOADED, 2, {})


def test_encode_maps_key_value_and_headers(tmp_path):
    record = uploaded_record(kafka_settings(tmp_path), b"hello")
    assert record.topic == "docqa.document.uploaded"
    payload = json.loads(record.value)
    assert record.key == payload["document_id"].encode()
    headers = dict(record.headers)
    assert headers["event-type"] == b"document.uploaded"
    assert headers["schema-version"] == b"1"
    assert headers["content-type"] == b"application/json"
    assert headers["correlation-id"] == b"req-1"
    with pytest.raises(SchemaError):
        encode(UPLOADED, "t", "k", {"document_id": "x"})


def _message(record, **changes) -> FakeMessage:
    fields = {"key": record.key, "value": record.value, "headers": record.headers}
    fields.update(changes)
    return FakeMessage(record.topic, 0, 0, fields["key"], fields["value"], fields["headers"])


@pytest.mark.parametrize("change, match", [
    ({"value": b"{not json"}, "not JSON"),
    ({"value": None}, "no value"),
    ({"headers": [("event-type", b"document.uploaded")]}, "schema-version"),
    ({"headers": [("event-type", b"document.uploaded"), ("schema-version", b"9")]},
     "no schema for document.uploaded v9"),
    ({"headers": [("event-type", b"question.answered"), ("schema-version", b"1")]},
     "expected event type"),
    ({"headers": [("event-type", b"document.uploaded"), ("schema-version", "\u00b2".encode())]},
     "invalid schema-version"),
    ({"value": b'{"size_bytes": 1' + b"0" * 5000 + b"}"}, "not JSON"),
    ({"key": b"0123456789abcdef"}, "does not match document_id"),
    ({"value": b'{"document_id": "x"}'}, "invalid"),
])
def test_decode_rejects_poison_records(tmp_path, change, match):
    record = uploaded_record(kafka_settings(tmp_path), b"hello")
    with pytest.raises(PoisonMessage, match=match):
        decode(_message(record, **change), UPLOADED, key_field="document_id")


def test_decode_reads_a_real_confluent_message(tmp_path):
    confluent_kafka = pytest.importorskip("confluent_kafka")
    record = uploaded_record(kafka_settings(tmp_path), b"hello")
    msg = confluent_kafka.Message(topic=record.topic, partition=2, offset=7, key=record.key,
                                  value=record.value, headers=record.headers)
    event = decode(msg, UPLOADED, key_field="document_id")
    assert event.version == 1 and event.correlation_id == "req-1"
    assert event.key == event.payload["document_id"]


def test_client_configuration_is_accepted_by_librdkafka(tmp_path):
    confluent_kafka = pytest.importorskip("confluent_kafka")
    assert PARTITION_EOF == confluent_kafka.KafkaError._PARTITION_EOF
    settings = replace(kafka_settings(tmp_path), kafka_bootstrap_servers="127.0.0.1:1")
    for role in ("api", "worker", "analytics"):
        conf = producer_config(settings, role)
        assert conf["acks"] == "all" and conf["enable.idempotence"] is True
        confluent_kafka.Producer({**conf, "log_level": 0}).flush(0)
    assert producer_config(settings, "analytics")["queue.buffering.max.messages"] == 10000
    conf = consumer_config(settings, "docqa-ingest", "worker")
    assert conf["enable.auto.commit"] is False and conf["auto.offset.reset"] == "earliest"
    confluent_kafka.Consumer({**conf, "log_level": 0}).close()


def test_settings_from_env_and_kafka_mode_needs_a_broker(monkeypatch):
    monkeypatch.setenv("INGEST_MODE", "kafka")
    monkeypatch.setenv("KAFKA_TOPIC_DLT", "custom.dlt")
    monkeypatch.setenv("ANALYTICS_EVENTS", "false")
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    settings = Settings.from_env()
    assert settings.topic_dead_letter == "custom.dlt" and settings.analytics_events is False
    with pytest.raises(ValueError, match="needs KAFKA_BOOTSTRAP_SERVERS"):
        settings.resolved_ingest_mode()
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    assert Settings.from_env().resolved_ingest_mode() == "kafka"


def test_blob_store_is_content_addressed_and_checked(tmp_path):
    blobs = BlobStore(tmp_path)
    digest = blobs.put(b"abc")
    assert blobs.put(b"abc") == digest and blobs.get(digest) == b"abc"
    blobs.path(digest).write_bytes(b"tampered")
    with pytest.raises(BlobCorrupt):
        blobs.get(digest)
    with pytest.raises(BlobMissing):
        blobs.get("f" * 64)


# publishers ------------------------------------------------------------------------------

def test_a_record_the_client_refuses_is_a_publish_error(tmp_path):
    class Refusing:
        def produce(self, *args, **kwargs):
            raise RuntimeError("Broker: Message size too large")

    with pytest.raises(PublishError, match="too large"):
        SyncPublisher(Refusing(), 1.0).publish(uploaded_record(kafka_settings(tmp_path), b"x"))


def test_sync_publisher_waits_for_the_acknowledgement(tmp_path):
    broker = InMemoryBroker()
    record = uploaded_record(kafka_settings(tmp_path), b"hello")
    delivery = SyncPublisher(broker.producer(), 1.0).publish(record)
    assert delivery.partition == zlib.crc32(record.key) % 3 and delivery.offset == 0
    broker.available = False
    with pytest.raises(PublishError, match="timed out"):
        SyncPublisher(broker.producer(), 1.0).publish(record)
    with pytest.raises(PublishError, match="queue full"):
        SyncPublisher(broker.producer(max_buffer=0), 1.0).publish(record)


def test_async_publisher_never_raises_and_counts_drops(tmp_path):
    broker = InMemoryBroker()
    record = uploaded_record(kafka_settings(tmp_path), b"hello")
    full = AsyncPublisher(broker.producer(max_buffer=1), start_thread=False)
    assert full.publish(record) is True
    assert full.publish(record) is False  # the bounded buffer is full: dropped, not blocked
    assert full.stats()["dropped_buffer_full"] == 1 and full.stats()["in_buffer"] == 1
    full.poll()
    assert full.stats()["delivered"] == 1

    broker.available = False
    down = AsyncPublisher(broker.producer(), start_thread=False)
    assert down.publish(record) is True
    assert down.close(0.1) == 0
    assert down.stats()["delivery_failed"] == 1

    class Exploding:
        def produce(self, *a, **k):
            raise RuntimeError("boom")

        def flush(self, timeout):
            return 0

    broken = AsyncPublisher(Exploding(), start_thread=False)
    assert broken.publish(record) is False and broken.stats()["errors"] == 1


# worker ------------------------------------------------------------------------------------

def test_backoff_doubles_and_is_capped():
    assert [backoff_ms(a, 500, 1500) for a in (1, 2, 3, 4)] == [500, 1000, 1500, 1500]


def test_worker_commits_only_after_the_sqlite_write(bus):
    record = uploaded_record(bus.settings, PDF.read_bytes(), PDF.name, bus.blobs)
    produce(bus.broker, record)
    doc_id = json.loads(record.value)["document_id"]
    consumer = bus.broker.consumer(bus.settings.ingest_group_id)
    seen_at_commit = []
    original_commit = consumer.commit

    def checking_commit(**kwargs):
        seen_at_commit.append((DocQA(bus.settings).store.get_document(doc_id) is not None,
                               len(bus.records(bus.settings.topic_ingested))))
        return original_commit(**kwargs)

    consumer.commit = checking_commit
    stats = bus.drain(consumer).stats
    assert seen_at_commit == [(True, 1)]  # stored and document.ingested acknowledged first
    assert stats.ingested == 1 and stats.committed == 1 and stats.lag == {
        "docqa.document.uploaded[0]": 0, "docqa.document.uploaded[1]": 0,
        "docqa.document.uploaded[2]": 0}
    assert bus.committed(doc_id) == 1
    assert DocQA(bus.settings).store.get_job(doc_id).status == "ingested"


def test_uncommitted_record_is_redelivered_and_ingested_once(bus):
    record = uploaded_record(bus.settings, PDF.read_bytes(), PDF.name, bus.blobs)
    produce(bus.broker, record)
    doc_id = json.loads(record.value)["document_id"]

    bus.broker.available = False  # the SQLite write succeeds, document.ingested cannot be sent
    with pytest.raises(WorkerStopped):
        bus.drain()
    assert bus.committed(doc_id) is None
    chunks = DocQA(bus.settings).store.counts()["chunks"]
    assert chunks > 0

    bus.broker.available = True  # restart: the same group resumes from the committed offset
    stats = bus.drain().stats
    assert stats.consumed == 1 and stats.already_stored == 1 and stats.ingested == 0
    assert DocQA(bus.settings).store.counts()["chunks"] == chunks  # no duplicate chunks
    ingested = [json.loads(m.value()) for m in bus.records(bus.settings.topic_ingested)]
    assert len(ingested) == 1 and ingested[0]["already_stored"] is True
    assert bus.committed(doc_id) == 1


def test_transient_failure_is_retried_with_backoff(bus, monkeypatch):
    record = uploaded_record(bus.settings, PDF.read_bytes(), PDF.name, bus.blobs)
    produce(bus.broker, record)
    worker = bus.worker()
    real = worker.qa.ingest_bytes
    calls = []

    def flaky(data, filename):
        calls.append(1)
        if len(calls) == 1:
            raise EmbeddingError("OpenAI returned HTTP 500")
        return real(data, filename)

    monkeypatch.setattr(worker.qa, "ingest_bytes", flaky)
    stats = worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
    assert stats.retries == 1 and stats.ingested == 1 and stats.dead_lettered == 0
    assert bus.sleeps == [0.01]
    assert json.loads(bus.records(bus.settings.topic_ingested)[0].value())["attempts"] == 2


def failing_store(monkeypatch, bus, worker, calls: int):
    """The worker's database is away for the first ``calls`` calls of either kind."""
    left = [calls]

    def away(real):
        def call(*args, **kwargs):
            if left[0] > 0:
                left[0] -= 1
                raise sqlite3.OperationalError("unable to open database file")
            return real(*args, **kwargs)
        return call

    for owner, name in ((worker.qa, "ingest_bytes"), (worker.qa.store, "finish_job"),
                        (worker.qa.store, "start_attempt")):
        monkeypatch.setattr(owner, name, away(getattr(owner, name)))


def test_a_database_outage_is_waited_out_without_using_up_attempts(bus, monkeypatch):
    doc_id = bus.upload(PDF.name, PDF.read_bytes()).json()["id"]
    worker = bus.worker()
    failing_store(monkeypatch, bus, worker, calls=10)  # more than KAFKA_MAX_ATTEMPTS
    stats = worker.run(idle_timeout_s=5, max_messages=1, stats_interval_s=3600)
    assert stats.waits == 10 and stats.retries == 0 and stats.dead_lettered == 0
    assert stats.consumed == 1 and stats.ingested == 1 and stats.committed == 1
    assert bus.sleeps[:4] == [0.01, 0.02, 0.04, 0.08]
    assert json.loads(bus.records(bus.settings.topic_ingested)[0].value())["attempts"] == 1
    assert bus.client.get(f"/documents/{doc_id}").json()["status"] == "ingested"


def test_a_lasting_database_outage_leaves_the_record_for_later(bus, monkeypatch):
    doc_id = bus.upload(PDF.name, PDF.read_bytes()).json()["id"]
    worker = bus.worker()
    failing_store(monkeypatch, bus, worker, calls=10**9)
    stats = worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
    assert stats.committed == 0 and stats.dead_lettered == 0 and bus.committed(doc_id) is None
    assert bus.drain().stats.ingested == 1  # a healthy worker finds it


def test_a_statement_that_always_times_out_does_not_block_its_partition(bus, monkeypatch):
    slow = bus.upload("slow.txt", b"a_a_a_a_a_a").json()["id"]
    worker = bus.worker()

    def too_slow(data, filename):
        raise psycopg.errors.QueryCanceled("canceling statement due to statement timeout")

    monkeypatch.setattr(worker.qa, "ingest_bytes", too_slow)
    stats = worker.run(idle_timeout_s=0.5, max_messages=1, stats_interval_s=3600)
    assert stats.dead_lettered == 1 and stats.retries == 2 and stats.waits == 0
    assert bus.client.get(f"/documents/{slow}").json()["status"] == "failed"


def test_a_rewind_that_fails_stops_the_worker_instead_of_skipping_the_record(bus, monkeypatch):
    doc_id = bus.upload(PDF.name, PDF.read_bytes()).json()["id"]
    [first] = bus.records(bus.settings.topic_uploaded)
    other = uploaded_record(bus.settings, b"Parking is free.", "a.txt", bus.blobs)
    produce(bus.broker, OutgoingRecord(other.topic, first.key(), b"{}", other.headers))
    worker = bus.worker()  # the second record is on the same partition
    failing_store(monkeypatch, bus, worker, calls=1)

    def seek(partition):
        raise RuntimeError("Local: Erroneous state")

    monkeypatch.setattr(worker.consumer, "seek", seek)
    with pytest.raises(WorkerStopped, match="could not rewind"):
        worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
    assert bus.committed(doc_id) is None
    assert bus.drain().stats.ingested == 1


def test_a_failed_status_that_cannot_be_written_is_not_skipped(bus, monkeypatch):
    doc_id = bus.upload("broken.pdf", CORRUPT_PDF).json()["id"]
    worker = bus.worker()
    real, calls = worker.qa.store.finish_job, []

    def finish_job(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise sqlite3.OperationalError("database is locked")
        return real(*args, **kwargs)

    monkeypatch.setattr(worker.qa.store, "finish_job", finish_job)
    stats = worker.run(idle_timeout_s=5, max_messages=1, stats_interval_s=3600)
    assert stats.waits == 1 and stats.dead_lettered == 1
    assert bus.client.get(f"/documents/{doc_id}").json()["status"] == "failed"


def test_a_correction_that_equals_another_file_retires_the_old_version_in_kafka_mode(bus):
    bus.upload("a.txt", b"The limit is 100 EUR per night.")
    bus.upload("b.txt", b"The limit is 200 EUR per night.")
    bus.drain()
    response = bus.upload("b.txt", b"The limit is 100 EUR per night.")
    assert response.status_code == 200 and response.json()["replaced"]
    assert [d["source"] for d in bus.client.get("/documents").json()["documents"]] == ["a.txt"]


def test_a_queued_upload_without_an_event_is_published_when_it_is_sent_again(bus):
    data = PDF.read_bytes()
    sha = content_hash(data)
    bus.api_qa.store.queue_job(sha[:16], sha, PDF.name, "req-0")  # the API died right after this
    response = bus.upload(PDF.name, data)
    assert response.status_code == 202 and response.json()["status"] == "queued"
    assert len(bus.records(bus.settings.topic_uploaded)) == 1
    assert bus.upload(PDF.name, data).status_code == 202  # one event more does no harm
    stats = bus.drain().stats
    assert stats.ingested == 1 and stats.already_stored == 1
    assert bus.client.get(f"/documents/{sha[:16]}").json()["status"] == "ingested"


def test_a_record_that_kills_its_worker_is_dead_lettered_in_the_end(bus, monkeypatch):
    doc_id = bus.upload(PDF.name, PDF.read_bytes()).json()["id"]

    class Killed(BaseException):
        """Stands for SIGKILL: no handler of the worker runs."""

    def killed(data, filename):
        raise Killed

    for _ in range(bus.settings.max_attempts):
        worker = bus.worker()
        monkeypatch.setattr(worker.qa, "ingest_bytes", killed)
        with pytest.raises(Killed):
            worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
        assert bus.committed(doc_id) is None
    worker = bus.worker()
    monkeypatch.setattr(worker.qa, "ingest_bytes", killed)  # not even called again
    stats = worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
    assert stats.dead_lettered == 1 and stats.committed == 1
    [dlt] = bus.records(bus.settings.topic_dead_letter)
    assert headers_to_dict(dlt.headers())["dlt-error-type"] == "RecordAbandoned"
    assert bus.client.get(f"/documents/{doc_id}").json()["status"] == "failed"
    # sending the file again starts from zero
    assert bus.upload(PDF.name, PDF.read_bytes()).status_code == 202
    assert bus.drain().stats.ingested == 1


def test_a_redelivered_old_version_does_not_come_back(bus):
    old = bus.upload("limits.txt", b"The limit is 100 EUR per night.").json()["id"]
    bus.drain()
    first = bus.records(bus.settings.topic_uploaded)[0]
    new = bus.upload("limits.txt", b"The limit is 120 EUR per night.").json()["id"]
    bus.drain()
    produce(bus.broker, OutgoingRecord(first.topic(), first.key(), first.value(),
                                       first.headers()))
    stats = bus.drain().stats
    assert stats.superseded == 1 and stats.committed == 1 and stats.ingested == 0
    listed = bus.client.get("/documents").json()["documents"]
    assert [d["id"] for d in listed] == [new]
    replaced = bus.client.get(f"/documents/{old}").json()
    assert replaced["status"] == "replaced" and replaced["source"] == "limits.txt"
    # one document is ingested, not two
    assert bus.client.get("/health").json()["ingest_jobs"] == {"queued": 0, "ingested": 1,
                                                               "failed": 0}


def test_a_redelivery_bumps_the_cache_revision_again(bus):
    class CountingCache:
        bumps = 0

        def bump_revision(self):
            self.bumps += 1

    data = PDF.read_bytes()
    bus.upload(PDF.name, data)
    DocQA(bus.settings).ingest_bytes(data, PDF.name)  # a worker that died before its bump
    worker = bus.worker()
    worker.qa.cache = CountingCache()
    stats = worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
    assert stats.already_stored == 1 and worker.qa.cache.bumps == 1


def test_a_worker_with_another_embedder_stops_without_committing(bus):
    bus.api_qa.ingest_paths([SAMPLE_DIR / "office-guide.md"])
    doc_id = bus.upload(PDF.name, PDF.read_bytes()).json()["id"]
    worker = bus.worker()
    DocQA(bus.settings, embedder=OtherEmbedder()).close()  # re-embeds the corpus
    with pytest.raises(WorkerStopped, match="same embedder settings"):
        worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
    assert worker.qa.store.get_job(doc_id).attempts == 0  # restarts do not use the record up
    assert bus.committed(doc_id) is None and bus.records(bus.settings.topic_dead_letter) == []


def test_heartbeat_moves_while_a_record_is_processed_but_not_for_ever(bus, tmp_path, monkeypatch):
    import threading

    from docqa.events import worker as worker_mod

    monkeypatch.setattr(worker_mod, "HEARTBEAT_EVERY_S", 0.05)
    beat = tmp_path / "beat"
    bus.upload(PDF.name, PDF.read_bytes())
    worker = bus.worker()
    worker.heartbeat_file = str(beat)
    real = worker.qa.ingest_bytes
    moved, stopped = [], []

    def beats_within(seconds: float) -> bool:
        beat.unlink(missing_ok=True)
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if beat.exists():
                return True
            time.sleep(0.01)
        return False

    def slow(data, filename):
        moved.append(beats_within(10))
        monkeypatch.setattr(worker_mod, "RECORD_DEADLINE_S", 0.0)  # taken for stuck
        time.sleep(0.2)  # a beat that was under way ends
        stopped.append(not beats_within(0.5))
        return real(data, filename)

    monkeypatch.setattr(worker.qa, "ingest_bytes", slow)
    worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
    assert moved == [True] and stopped == [True]
    assert not [t for t in threading.enumerate() if t.name == "heartbeat" and t.is_alive()
                and worker._closed.is_set() and t.join(5) is None and t.is_alive()]


def test_a_dead_letter_too_large_with_its_headers_goes_without_the_value(bus):
    good = uploaded_record(bus.settings, PDF.read_bytes(), PDF.name)
    value = b"\xff" + b"x" * 950_000
    produce(bus.broker, OutgoingRecord(good.topic, good.key, value, good.headers))
    bus.drain()
    [dlt] = bus.records(bus.settings.topic_dead_letter)
    headers = headers_to_dict(dlt.headers())
    assert dlt.value() == b"" and headers["dlt-value-omitted"] == "950001 bytes"
    assert headers["dlt-reason"] == "poison" and headers["dlt-original-offset"] == "0"


def test_dead_letter_after_max_attempts(bus):
    # The blob was never written: possibly transient on a shared volume, so retried.
    record = uploaded_record(bus.settings, PDF.read_bytes(), PDF.name)
    produce(bus.broker, record)
    doc_id = json.loads(record.value)["document_id"]
    stats = bus.drain().stats
    assert stats.retries == 2 and stats.dead_lettered == 1 and stats.committed == 1
    assert bus.sleeps == [0.01, 0.02]
    [dlt] = bus.records(bus.settings.topic_dead_letter)
    headers = headers_to_dict(dlt.headers())
    assert headers["dlt-reason"] == "max-attempts" and headers["dlt-attempts"] == "3"
    assert headers["dlt-error-type"] == "BlobMissing"
    assert headers["dlt-original-topic"] == "docqa.document.uploaded"
    assert headers["dlt-original-offset"] == "0"
    assert headers["dlt-consumer-group"] == "docqa-ingest"
    assert headers["event-type"] == "document.uploaded"  # original headers are kept
    assert headers["correlation-id"] == "req-1"
    assert dlt.value() == record.value and dlt.key() == record.key
    job = DocQA(bus.settings).store.get_job(doc_id)
    assert job.status == "failed" and job.attempts == 3 and "BlobMissing" in job.error
    assert bus.committed(doc_id) == 1


def test_corrupt_pdf_is_dead_lettered_without_retries(bus):
    record = uploaded_record(bus.settings, CORRUPT_PDF, "broken.pdf", bus.blobs)
    produce(bus.broker, record)
    stats = bus.drain().stats
    assert stats.retries == 0 and stats.dead_lettered == 1 and bus.sleeps == []
    headers = headers_to_dict(bus.records(bus.settings.topic_dead_letter)[0].headers())
    assert headers["dlt-reason"] == "non-retriable" and headers["dlt-error-type"] == "IngestError"
    assert headers["dlt-attempts"] == "1"


def test_poison_record_is_dead_lettered_and_the_worker_moves_on(bus):
    good = uploaded_record(bus.settings, PDF.read_bytes(), PDF.name, bus.blobs)
    # Same key, so both land in one partition and the poison record comes first.
    produce(bus.broker, OutgoingRecord(good.topic, good.key, b"\xff not json", good.headers))
    produce(bus.broker, good)
    consumer = bus.broker.consumer(bus.settings.ingest_group_id)
    consumer.push_error(FakeKafkaError(PARTITION_EOF))
    consumer.push_error(FakeKafkaError(-195, "Local: Broker transport failure"))
    stats = bus.drain(consumer).stats
    assert stats.poison == 1 and stats.ingested == 1 and stats.committed == 2
    assert stats.consumer_errors == 1  # end of partition is not counted as an error
    [dlt] = bus.records(bus.settings.topic_dead_letter)
    assert headers_to_dict(dlt.headers())["dlt-reason"] == "poison"
    assert dlt.value() == b"\xff not json"


def test_failed_commit_is_counted_and_the_record_redelivered_harmlessly(bus):
    record = uploaded_record(bus.settings, PDF.read_bytes(), PDF.name, bus.blobs)
    produce(bus.broker, record)
    consumer = bus.broker.consumer(bus.settings.ingest_group_id)
    consumer.fail_next_commits = 1
    assert bus.drain(consumer).stats.commit_failures == 1
    again = bus.drain().stats
    assert again.already_stored == 1 and again.committed == 1


def test_stop_during_backoff_leaves_the_record_uncommitted(bus):
    record = uploaded_record(bus.settings, PDF.read_bytes(), PDF.name)  # blob missing
    produce(bus.broker, record)
    worker = bus.worker()
    worker.sleep = lambda seconds: worker.stop()  # SIGTERM arrives while backing off
    stats = worker.run(idle_timeout_s=0.05, stats_interval_s=3600)
    assert stats.dead_lettered == 0 and stats.committed == 0
    assert worker.consumer.closed
    assert bus.committed(json.loads(record.value)["document_id"]) is None


def test_backoff_wait_is_cut_short_by_stop(tmp_path):
    import threading
    import time

    bus = Bus(tmp_path, retry_backoff_ms=10_000)
    produce(bus.broker, uploaded_record(bus.settings, PDF.read_bytes(), PDF.name))  # no blob
    worker = IngestWorker(bus.settings, DocQA(bus.settings),
                          bus.broker.consumer(bus.settings.ingest_group_id), bus.broker.producer())
    threading.Timer(0.2, worker.stop).start()
    started = time.monotonic()
    stats = worker.run(stats_interval_s=3600)
    assert time.monotonic() - started < 5  # did not sit out the 10 s backoff
    assert stats.retries == 1 and stats.committed == 0


def test_analytics_waits_for_the_database_and_skips_what_it_refuses(bus, monkeypatch):
    class Sink:
        calls = 0

        def record_question(self, payload):
            self.calls += 1
            if self.calls <= 2:
                raise sqlite3.OperationalError("database is locked")
            if self.calls == 4:
                raise sqlite3.IntegrityError("CHECK constraint failed")
            return True

    for question in ("One question here?", "Another question here?", "A third question?"):
        bus.client.post("/ask", json={"question": question})
    bus.analytics.poll()
    consumer = AnalyticsConsumer(bus.broker.consumer("docqa-analytics"),
                                 bus.settings.topic_questions, sink=Sink())
    monkeypatch.setattr(consumer._stop, "wait", lambda seconds: False)
    real, read = consumer.consumer.poll, []

    def poll(timeout):
        msg = real(timeout)
        read.extend([msg] if msg else [])
        return msg

    monkeypatch.setattr(consumer.consumer, "poll", poll)
    summary = consumer.run(idle_timeout_s=0.05)
    assert consumer.sink.calls == 5  # two waits, then one call for each question
    assert len(read) == 5  # polled between the waits, so it stays in its group
    assert summary["questions"] == 3 and summary["stored_in_postgres"] == 2
    assert summary["invalid_events"] == 1


# API: 202 flow end to end -----------------------------------------------------------------

def test_upload_is_accepted_ingested_by_the_worker_and_answered(bus):
    response = bus.upload(PDF.name, PDF.read_bytes())
    assert response.status_code == 202
    body = response.json()
    doc_id = body["id"]
    assert body["status"] == "queued" and response.headers["location"] == f"/documents/{doc_id}"
    assert body["event"]["topic"] == "docqa.document.uploaded"
    [uploaded] = bus.records(bus.settings.topic_uploaded)
    assert uploaded.key() == doc_id.encode()
    assert uploaded.partition() == zlib.crc32(doc_id.encode()) % 3 == body["event"]["partition"]
    assert bus.client.get(f"/documents/{doc_id}").json()["status"] == "queued"
    assert bus.client.get("/health").json()["ingest_jobs"]["queued"] == 1

    bus.drain()
    doc = bus.client.get(f"/documents/{doc_id}").json()
    assert doc["status"] == "ingested" and doc["title"] == "IT Security Policy"
    [ingested] = bus.records(bus.settings.topic_ingested)
    event = json.loads(ingested.value())
    assert ingested.key() == doc_id.encode() and event["chunks"] == doc["chunks"]
    assert headers_to_dict(ingested.headers())["correlation-id"] == body["correlation_id"]

    answer = bus.client.post("/ask", json={"question": "How long must passwords be?"},
                             headers={"X-Request-ID": "trace-42"})
    assert answer.status_code == 200 and answer.headers["x-request-id"] == "trace-42"
    assert answer.json()["citations"][0]["doc_id"] == doc_id

    again = bus.upload("copy.pdf", PDF.read_bytes())  # same bytes: already ingested
    assert again.status_code == 200 and again.json()["created"] is False
    assert len(bus.records(bus.settings.topic_uploaded)) == 1


def test_corrupt_upload_ends_failed_and_in_the_dead_letter_topic(bus):
    response = bus.upload("broken.pdf", CORRUPT_PDF)
    assert response.status_code == 202
    bus.drain()
    doc = bus.client.get(f"/documents/{response.json()['id']}").json()
    assert doc["status"] == "failed" and "cannot read PDF" in doc["error"]
    listed = bus.client.get("/documents").json()["documents"]
    assert [d["status"] for d in listed] == ["failed"]
    assert len(bus.records(bus.settings.topic_dead_letter)) == 1


def test_upload_rules_in_kafka_mode(bus):
    assert bus.upload("data.csv", b"a,b").status_code == 415
    assert bus.upload("empty.txt", b"").status_code == 422
    assert bus.upload("n" * 260 + ".txt", b"Some text.").status_code == 422
    assert bus.client.get("/documents").json()["documents"] == []  # not a failed job
    assert bus.client.get("/documents/0123456789abcdef").status_code == 404
    bus.broker.available = False
    response = bus.upload("notes.txt", b"Some text that is worth keeping.")
    assert response.status_code == 503
    assert bus.client.get("/documents").json()["documents"][0]["status"] == "failed"
    assert bus.records(bus.settings.topic_uploaded) == []


# question analytics -----------------------------------------------------------------------

def test_ask_publishes_a_question_event_without_the_raw_text(bus):
    bus.api_qa.ingest_paths([SAMPLE_DIR])
    question = "How long must passwords be?"
    bus.client.post("/ask", json={"question": question})
    bus.client.post("/ask", json={"question": "Can employees bring their dogs to the office?"})
    bus.analytics.poll()
    by_refused = {json.loads(m.value())["refused"]: m
                  for m in bus.records(bus.settings.topic_questions)}
    answered, refused = by_refused[False], by_refused[True]
    event = json.loads(answered.value())
    assert answered.key() == question_hash(question).encode() == event["question_sha256"].encode()
    assert "question" not in event and question not in answered.value().decode()
    assert event["refused"] is False and event["citation_count"] == 1
    assert event["top_source"]["bm25"]["rank"] >= 1 and event["latency_ms"] > 0
    assert json.loads(refused.value())["refused"] is True
    assert bus.analytics.stats()["delivered"] == 2


def test_ask_still_answers_when_analytics_cannot_be_delivered(bus):
    bus.api_qa.ingest_paths([SAMPLE_DIR])
    bus.broker.available = False
    response = bus.client.post("/ask", json={"question": "How long must passwords be?"})
    assert response.status_code == 200 and not response.json()["refused"]
    bus.analytics.poll()
    assert bus.analytics.stats()["delivery_failed"] == 1


def test_include_question_flag_adds_the_raw_text(tmp_path):
    bus = Bus(tmp_path, analytics_include_question=True)
    bus.client.post("/ask", json={"question": "Anything at all?"})
    bus.analytics.poll()
    assert json.loads(bus.records(bus.settings.topic_questions)[0].value())["question"] == \
        "Anything at all?"


def test_analytics_consumer_aggregates_and_skips_duplicates(bus):
    bus.api_qa.ingest_paths([SAMPLE_DIR])
    for q in ("How long must passwords be?", "How long must passwords be?",
              "Which airline gives the company a corporate discount?"):
        bus.client.post("/ask", json={"question": q})
    bus.analytics.poll()
    first = bus.records(bus.settings.topic_questions)[0]
    resent = OutgoingRecord(first.topic(), first.key(), first.value(), first.headers())
    produce(bus.broker, resent)  # an at-least-once duplicate with the same event_id
    produce(bus.broker, OutgoingRecord(first.topic(), b"x", b"{}", first.headers()))
    consumer = AnalyticsConsumer(bus.broker.consumer("docqa-analytics"),
                                 bus.settings.topic_questions, bus.settings.topic_ingested)
    summary = consumer.run(idle_timeout_s=0.05)
    assert summary["questions"] == 3 and summary["refused"] == 1
    assert summary["refusal_rate"] == pytest.approx(1 / 3, abs=1e-4)
    assert summary["duplicates_skipped"] == 1 and summary["invalid_events"] == 1
    assert 0 < summary["mean_support"] <= 1


def test_sync_mode_publishes_nothing_and_needs_no_broker(make_client):
    client = make_client(ingest_sample=True)
    health = client.get("/health").json()
    assert health["ingest_mode"] == "sync"
    assert health["events"] == {"kafka": False, "uploads": None, "analytics": None}
    assert client.post("/ask", json={"question": "How long must passwords be?"}).status_code == 200
