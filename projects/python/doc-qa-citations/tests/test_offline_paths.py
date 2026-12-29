# Author: Animesh Kumar Dubey

"""Failure and edge paths that need no running service: Redis errors fail open, the
event clients' wiring, Kafka helpers against fake admin clients, the publishers' error
handling, the worker's heartbeat, errors and lag, and the Postgres retrieval modes over a
store double that returns fixed rankings."""

import logging
from types import SimpleNamespace

import numpy as np
import pytest

from docqa.cache import CachedEmbedder, RedisCache, build_cache
from docqa.events import kafka as kafka_mod
from docqa.events.analytics import AnalyticsConsumer
from docqa.events.clients import EventClients
from docqa.events.codec import OutgoingRecord
from docqa.events.kafka import (
    _error_logger,
    admin_config,
    ensure_topics,
    make_admin,
    make_consumer,
    make_producer,
    missing_topics,
    topic_specs,
)
from docqa.events.memory import PARTITION_EOF, FakeKafkaError, InMemoryBroker
from docqa.events.publishers import AsyncPublisher, PublishError, SyncPublisher
from docqa.events.worker import IngestWorker, WorkerStopped
from docqa.retrieval import Retriever
from docqa.service import DocQA
from docqa.store import ChunkRow
from tests.conftest import make_settings


class BrokenRedis:
    """A redis client whose every command fails, as when the server is unreachable."""

    def register_script(self, _source):
        def run(**_kwargs):
            raise ConnectionError("redis down")
        return run

    def __getattr__(self, name):
        def fail(*_args, **_kwargs):
            raise ConnectionError("redis down")
        return fail


class DictRedis:
    """Just enough of a redis client for the cache's get/set/incr and the rate script."""

    def __init__(self):
        self.data = {}
        self.counts = {}

    def register_script(self, _source):
        def run(keys, args):
            self.counts[keys[0]] = self.counts.get(keys[0], 0) + 1
            return self.counts[keys[0]], int(args[0])
        return run

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value, ex=None):
        self.data[key] = value.encode() if isinstance(value, str) else value

    def incr(self, key):
        self.data[key] = int(self.data.get(key, 0)) + 1
        return self.data[key]

    def ping(self):
        return True


# Redis ------------------------------------------------------------------------------------

def test_redis_errors_fail_open_and_are_counted(caplog):
    cache = RedisCache(BrokenRedis(), prefix="t:")
    with caplog.at_level(logging.WARNING):
        assert cache.ping() is False
        assert cache.corpus_revision() is None
        assert cache.bump_revision() is None
        assert cache.get_answer("k") is None
        cache.set_answer("k", {"a": 1})
        assert cache.get_embedding("e", "text") is None
        cache.set_embedding("e", "text", np.ones(3))
        decision = cache.hit_rate_limit("ask", "id", limit=5, window_s=60)
    assert decision.allowed and decision.remaining == 5 and decision.retry_after_s == 0
    assert cache.stats()["errors"] == 7  # a failed ping is not an error
    assert "continuing without it" in caplog.text


def test_rate_limit_counts_within_a_window_and_reports_retry_after():
    cache = RedisCache(DictRedis(), prefix="t:")
    first = cache.hit_rate_limit("ask", "id", limit=1, window_s=60, now=120.0)
    second = cache.hit_rate_limit("ask", "id", limit=1, window_s=60, now=125.0)
    assert first.allowed and first.remaining == 0
    assert not second.allowed and second.retry_after_s == 55  # until the window ends
    late = cache.hit_rate_limit("ask", "id", limit=1, window_s=60, now=179.5)
    assert not late.allowed and late.retry_after_s == 1
    assert cache.stats()["rate_limited"] == 2


def test_cached_embedder_embeds_each_text_once():
    class Counting:
        name, dim = "counting", 2

        def __init__(self):
            self.seen = []

        def embed(self, texts):
            self.seen.extend(texts)
            return np.array([[len(t), 1.0] for t in texts], dtype=np.float32).reshape(-1, 2)

    inner = Counting()
    embedder = CachedEmbedder(inner, RedisCache(DictRedis()))
    assert embedder.name == "counting" and embedder.dim == 2
    first = embedder.embed(["ab", "abc"])
    again = embedder.embed(["abc", "ab"])
    assert inner.seen == ["ab", "abc"]
    assert np.allclose(again, first[::-1])
    assert embedder.embed([]).shape == (0, 2)


def test_build_cache_needs_a_url(tmp_path):
    assert build_cache(make_settings(tmp_path)) is None
    cache = build_cache(make_settings(tmp_path, redis_url="redis://127.0.0.1:1/0"))
    assert isinstance(cache, RedisCache) and cache.ping() is False


def test_ask_cached_hits_after_a_miss_and_skips_outages(tmp_path):
    cache = RedisCache(DictRedis(), prefix="t:")
    qa = DocQA(make_settings(tmp_path), cache=cache)
    doc = tmp_path / "note.md"
    doc.write_text("# Canteen\n\nThe canteen opens at eight in the morning on weekdays.\n")
    qa.ingest_paths([doc])
    body, hit = qa.ask_cached("When does the canteen open?")
    again, hit2 = qa.ask_cached("When does the canteen open?")
    assert (hit, hit2) == (False, True) and again == body

    qa_down = DocQA(make_settings(tmp_path), cache=RedisCache(BrokenRedis()))
    body, hit = qa_down.ask_cached("When does the canteen open?")
    assert hit is False and "answer" in body


# Event clients ----------------------------------------------------------------------------

def test_event_clients_without_kafka_publish_nothing(tmp_path):
    clients = EventClients.from_settings(make_settings(tmp_path))
    assert clients.uploads is None and clients.analytics is None
    assert not clients.kafka_ingest
    assert clients.publish_question({"question": "q"}, 1.0) is False
    assert clients.stats() == {"kafka": False, "uploads": None, "analytics": None}
    with pytest.raises(RuntimeError, match="not enabled"):
        clients.publish_uploaded(document_id="d", sha256="s", filename="f",
                                 content_type="text/plain", size_bytes=1, correlation_id=None)
    clients.close()


def test_event_clients_from_settings_build_both_publishers(tmp_path):
    broker = InMemoryBroker()
    roles = []

    def factory(role):
        roles.append(role)
        return broker.producer()

    settings = make_settings(tmp_path, kafka_bootstrap_servers="in-memory",
                             ingest_mode="kafka", analytics_events=True)
    clients = EventClients.from_settings(settings, factory)
    assert roles == ["api", "analytics"] and clients.kafka_ingest
    stats = clients.stats()
    assert stats["kafka"] and stats["uploads"] is not None and stats["analytics"] is not None
    clients.close(0.1)


def test_event_clients_default_factory_uses_confluent_producers(tmp_path):
    settings = make_settings(tmp_path, kafka_bootstrap_servers="127.0.0.1:1",
                             ingest_mode="sync", analytics_events=True)
    clients = EventClients.from_settings(settings)
    assert clients.uploads is None and clients.analytics is not None
    clients.analytics.close(0.1)


def test_bad_question_payloads_are_dropped_and_counted(tmp_path, caplog):
    broker = InMemoryBroker()
    analytics = AsyncPublisher(broker.producer(), start_thread=False)
    clients = EventClients(make_settings(tmp_path), analytics=analytics)
    with caplog.at_level(logging.WARNING):
        assert clients.publish_question({"not": "an answer"}, 1.0) is False
    assert analytics.stats()["dropped_invalid"] == 1


def test_close_warns_about_undelivered_analytics(tmp_path, caplog):
    class Stuck:
        def close(self, timeout_s):
            return 3

    clients = EventClients(make_settings(tmp_path), analytics=Stuck())
    with caplog.at_level(logging.WARNING):
        clients.close()
    assert "3 analytics events were not delivered" in caplog.text


# Kafka helpers ----------------------------------------------------------------------------

def test_error_logger_rate_limits_per_code(caplog, monkeypatch):
    clock = iter([0.0, 1.0, 120.0])
    monkeypatch.setattr(kafka_mod.time, "monotonic", lambda: next(clock))
    on_error = _error_logger("api producer", every_s=60)
    err = FakeKafkaError(-195, "all brokers down")
    with caplog.at_level(logging.WARNING):
        on_error(err)
        on_error(err)
        on_error(err)
    assert caplog.text.count("kafka api producer client error") == 2


def test_real_clients_can_be_built_without_a_broker(tmp_path):
    settings = make_settings(tmp_path, kafka_bootstrap_servers="127.0.0.1:1")
    assert admin_config(settings, 2.0)["socket.timeout.ms"] == 2000
    producer = make_producer(settings, "api")
    assert producer.flush(0) == 0
    make_consumer(settings, "group", "worker").close()
    assert make_admin(settings, 1.0) is not None


class FakeAdmin:
    def __init__(self, existing=(), fail=None):
        self.existing = set(existing)
        self.fail = fail or {}
        self.created = []

    def list_topics(self, timeout):
        return SimpleNamespace(topics={name: None for name in self.existing})

    def create_topics(self, topics, operation_timeout, request_timeout):
        futures = {}
        for topic in topics:
            self.created.append((topic.topic, topic.num_partitions, topic.replication_factor))
            exc = self.fail.get(topic.topic)
            futures[topic.topic] = SimpleNamespace(result=lambda timeout, exc=exc: _raise(exc))
        return futures


def _raise(exc):
    if exc is not None:
        raise exc


def test_missing_and_ensure_topics_with_an_admin_double(tmp_path):
    from confluent_kafka import KafkaError, KafkaException

    settings = make_settings(tmp_path, kafka_bootstrap_servers="in-memory")
    specs = topic_specs(settings)
    admin = FakeAdmin(existing=[specs[0].name])
    assert missing_topics(settings, specs, admin=admin) == [s.name for s in specs[1:]]

    exists = KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS))
    admin = FakeAdmin(fail={specs[0].name: exists})
    created = ensure_topics(settings, specs, admin=admin)
    assert created == [s.name for s in specs[1:]]
    assert admin.created[2] == (specs[2].name, 1, settings.kafka_replication_factor)

    denied = KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
    with pytest.raises(KafkaException):
        ensure_topics(settings, specs, admin=FakeAdmin(fail={specs[1].name: denied}))


# Publishers -------------------------------------------------------------------------------

RECORD = OutgoingRecord("topic", b"key", b"value", [])


class FullProducer:
    def produce(self, *args, **kwargs):
        raise BufferError("queue full")

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        raise RuntimeError("flush failed")

    def __len__(self):
        raise TypeError("no len")


class SilentProducer:
    """Accepts records but never acknowledges them."""

    def produce(self, *args, **kwargs):
        pass

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        return 1


def test_sync_publisher_errors():
    with pytest.raises(PublishError, match="queue full"):
        SyncPublisher(FullProducer(), 0.1).publish(RECORD)
    with pytest.raises(PublishError, match="no acknowledgement"):
        SyncPublisher(SilentProducer(), 0.05).publish(RECORD)


def test_async_publisher_counts_failures_and_survives_a_bad_producer(caplog):
    full = AsyncPublisher(FullProducer(), start_thread=False)
    assert full.publish(RECORD) is False
    stats = full.stats()
    assert stats["dropped_buffer_full"] == 1 and "in_buffer" not in stats
    assert full.close(0.1) == -1

    class Raising(SilentProducer):
        def produce(self, *args, **kwargs):
            raise RuntimeError("unexpected")

    broken = AsyncPublisher(Raising(), start_thread=False)
    with caplog.at_level(logging.ERROR):
        assert broken.publish(RECORD) is False
    assert broken.stats()["errors"] == 1

    ok = AsyncPublisher(SilentProducer(), start_thread=False)
    ok._on_delivery(FakeKafkaError(-192, "timed out"), None)
    assert ok.stats()["delivery_failed"] == 1


def test_async_publisher_poll_thread_keeps_going_after_errors():
    class FlakyPoll(SilentProducer):
        def __init__(self):
            self.polls = 0

        def poll(self, timeout):
            self.polls += 1
            if self.polls == 1:
                raise RuntimeError("poll failed")
            return 0

    producer = FlakyPoll()
    publisher = AsyncPublisher(producer, poll_interval_s=0.01)
    import time

    deadline = time.monotonic() + 2
    while producer.polls < 3 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert publisher.close(0.5) == 1
    assert producer.polls >= 3


# Worker -----------------------------------------------------------------------------------

def make_worker(tmp_path, consumer, **kwargs):
    settings = make_settings(tmp_path, kafka_bootstrap_servers="in-memory",
                             blob_dir=tmp_path / "blobs")
    broker = InMemoryBroker()
    return IngestWorker(settings, DocQA(settings), consumer, broker.producer(), **kwargs)


class ScriptedConsumer:
    """Returns the given messages from poll(), then None."""

    def __init__(self, messages, assignment=None):
        self.messages = list(messages)
        self.closed = False
        self._assignment = assignment

    def subscribe(self, topics, on_assign=None, on_revoke=None):
        self.on_assign, self.on_revoke = on_assign, on_revoke

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None

    def assignment(self):
        if self._assignment is None:
            raise RuntimeError("not assigned")
        return self._assignment

    def position(self, partitions):
        return partitions

    def get_watermark_offsets(self, tp, timeout, cached):
        return 2, 10

    def close(self):
        self.closed = True


def error_message(err):
    return SimpleNamespace(error=lambda: err)


def test_worker_stops_on_a_fatal_consumer_error_and_counts_others(tmp_path):
    consumer = ScriptedConsumer([
        error_message(FakeKafkaError(PARTITION_EOF)),
        error_message(FakeKafkaError(-195, "transport")),
        error_message(FakeKafkaError(-150, "fenced", fatal=True)),
    ])
    worker = make_worker(tmp_path, consumer)
    with pytest.raises(WorkerStopped, match="fatal consumer error"):
        worker.run(stats_interval_s=0)
    assert worker.stats.consumer_errors == 2 and consumer.closed


def test_worker_heartbeat_lag_and_rebalance_logging(tmp_path, caplog):
    beat = tmp_path / "beat"
    tp = SimpleNamespace(topic="docqa.document.uploaded", partition=0, offset=-1)
    consumer = ScriptedConsumer([], assignment=[tp])
    worker = make_worker(tmp_path, consumer, heartbeat_file=str(beat))
    with caplog.at_level(logging.INFO):
        worker.run(idle_timeout_s=0.01)
        consumer.on_assign(consumer, [tp])
        consumer.on_revoke(consumer, [tp])
    assert beat.read_text().strip().isdigit()
    assert worker.stats.lag == {"docqa.document.uploaded[0]": 8}
    assert "assigned docqa.document.uploaded[0]" in caplog.text
    assert "revoked docqa.document.uploaded[0]" in caplog.text


def test_worker_heartbeat_write_failure_is_only_logged(tmp_path, caplog):
    consumer = ScriptedConsumer([])
    worker = make_worker(tmp_path, consumer, heartbeat_file=str(tmp_path / "no" / "beat"))
    with caplog.at_level(logging.WARNING):
        worker._heartbeat(100.0)
        worker._heartbeat(101.0)  # within 5 s of the last beat: skipped
    assert caplog.text.count("not written") == 1
    assert worker.consumer_lag() == {}


def test_analytics_consumer_logs_errors_and_emits_on_interval(tmp_path, capsys):
    consumer = ScriptedConsumer([
        error_message(FakeKafkaError(PARTITION_EOF)),
        error_message(FakeKafkaError(-195, "transport")),
    ])
    import io

    out = io.StringIO()
    analytics = AnalyticsConsumer(consumer, "questions", None, out=out, interval_s=0)
    summary = analytics.run(idle_timeout_s=0.01)
    assert summary["questions"] == 0 and consumer.closed
    assert out.getvalue().count("\n") >= 2


# Postgres retrieval modes over a store double ---------------------------------------------

class PgStoreDouble:
    kind = "postgres"

    def __init__(self, chunks):
        self.chunks = chunks

    def search_fts(self, query, depth):
        return [(self.chunks[0], 0.9), (self.chunks[1], 0.5)]

    def search_vector(self, vector, depth):
        return [(self.chunks[1], 0.8), (self.chunks[2], 0.7)]

    def embedder_name(self):
        return "fake"

    def term_idf(self, terms):
        return {terms[0]: 2.0} if terms else {}


def test_pg_modes_rank_with_fts_vector_or_both(tmp_path):
    chunks = [ChunkRow(i, "d", "s", "T", 1, 0, 1, f"text {i}") for i in range(3)]

    class Embedder:
        name, dim = "fake", 2

        def embed(self, texts):
            return np.ones((len(texts), 2), dtype=np.float32)

    class Blank(Embedder):
        def embed(self, texts):
            return np.zeros((len(texts), 2), dtype=np.float32)

    settings = make_settings(tmp_path)
    retriever = Retriever(PgStoreDouble(chunks), Embedder(), settings)
    assert retriever.has_pg and "pg" in retriever.modes()

    fts = retriever.search("text", "pg-fts", 5)
    assert [h.chunk.id for h in fts] == [0, 1] and fts[0].fts.rank == 1 and fts[0].vector is None
    vec = retriever.search("text", "pg-vector", 5)
    assert [h.chunk.id for h in vec] == [1, 2] and vec[0].vector.score == 0.8
    both = retriever.search("text", "pg", 2)
    assert both[0].chunk.id == 1 and both[0].fts.rank == 2 and both[0].vector.rank == 1
    assert retriever.search("   ", "pg", 2) == []

    retriever.query_embedder = Blank()
    assert retriever.search("???", "pg-vector", 5) == []  # its cosine distance would be NaN
    assert [h.chunk.id for h in retriever.search("???", "pg", 5)] == [0, 1]

    idf = retriever.idf_for("text other", "pg")
    assert idf("text") == 2.0 and idf("missing") == 2.0

    plain = Retriever(SimpleNamespace(kind="sqlite"), Embedder(), settings)
    with pytest.raises(ValueError, match="needs PostgreSQL"):
        plain.search("text", "pg", 2)
    with pytest.raises(ValueError, match="mode must be one of"):
        plain.search("text", "nope", 2)
