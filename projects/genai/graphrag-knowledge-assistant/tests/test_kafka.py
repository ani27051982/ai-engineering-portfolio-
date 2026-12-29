# Author: Animesh Kumar Dubey

"""Kafka (needs KAFKA_BOOTSTRAP_SERVERS; the end-to-end tests also need DATABASE_URL).

Each test uses its own topic prefix and consumer groups, creates its topics through the
admin API and waits for partition leaders before producing."""

from __future__ import annotations

import time
from dataclasses import replace

import pytest

from graphrag_kb.cache import MemoryCache
from graphrag_kb.events.kafka import ensure_topics, make_consumer, make_producer, topic_specs
from graphrag_kb.events.publisher import DocumentPublisher, EventPublisher
from graphrag_kb.events.schemas import header_map
from graphrag_kb.events.worker import CommunityWorker, ExtractWorker, run_loop
from graphrag_kb.runtime import build_runtime

from .conftest import DATABASE_URL, KAFKA_BOOTSTRAP_SERVERS, corpus_docs, offline_settings, unique

pytestmark = pytest.mark.kafka


@pytest.fixture
def kafka_settings():
    if not KAFKA_BOOTSTRAP_SERVERS:
        pytest.skip("KAFKA_BOOTSTRAP_SERVERS is not set")
    prefix = unique("kgt") + "."
    settings = offline_settings(
        kafka_bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        topic_prefix=prefix,
        kafka_max_attempts=2,
        kafka_backoff_ms=50,
        community_debounce_s=0.5,
        community_max_wait_s=5.0,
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
        ready = all(
            t in meta.topics
            and meta.topics[t].partitions
            and all(p.leader >= 0 for p in meta.topics[t].partitions.values())
            for t in topics
        )
        if ready:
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


@pytest.fixture
def pg_runtime(kafka_settings, pg_schema):
    settings = replace(kafka_settings, database_url=DATABASE_URL, db_schema=pg_schema)
    from graphrag_kb.store.postgres import PostgresStore

    store = PostgresStore(DATABASE_URL, schema=pg_schema)
    rt = build_runtime(settings, store=store, cache=MemoryCache())
    yield rt
    store.close()


def test_topics_are_created_once(kafka_settings):
    assert ensure_topics(kafka_settings) == []
    from confluent_kafka.admin import AdminClient

    meta = AdminClient(kafka_settings.kafka_client_config()).list_topics(timeout=5)
    assert len(meta.topics[kafka_settings.topic_ingested].partitions) == 3
    assert len(meta.topics[kafka_settings.topic_graph_updated].partitions) == 1


def test_publisher_waits_for_the_ack_and_keys_by_doc_id(kafka_settings):
    publisher = DocumentPublisher(make_producer(kafka_settings, "api"), kafka_settings)
    doc = corpus_docs()[0]
    acks = [publisher.publish_ingested(doc, correlation_id="c-1") for _ in range(2)]
    assert acks[0]["partition"] == acks[1]["partition"] and acks[1]["offset"] == acks[0]["offset"] + 1
    (first, _) = drain(kafka_settings, kafka_settings.topic_ingested, 2)
    meta = header_map(first.headers())
    assert first.key() == doc.doc_id.encode() and meta["correlation-id"] == "c-1"
    assert meta["event-type"] == "kg.document.ingested" and meta["schema-version"] == "1"


@pytest.mark.postgres
def test_extract_and_community_workers_end_to_end(kafka_settings, pg_runtime):
    rt = pg_runtime
    docs = corpus_docs()
    publisher = DocumentPublisher(make_producer(kafka_settings, "api"), kafka_settings)
    for doc in docs:
        rt.store.upsert_document(doc)
        publisher.publish_ingested(doc)
    group = unique("kg-extract")
    worker = ExtractWorker(
        make_consumer(kafka_settings, group, "extract"),
        EventPublisher(make_producer(kafka_settings, "extract"), "extract"),
        rt.indexer,
        kafka_settings,
    )
    assert run_loop(worker, max_messages=len(docs), idle_timeout_s=30) == len(docs)
    assert worker.stats.processed == len(docs) and worker.stats.dead_lettered == 0
    assert rt.store.stats()["documents"] == 46 and rt.store.graph_revision() > 0

    community = CommunityWorker(
        make_consumer(kafka_settings, unique("kg-communities"), "communities"),
        EventPublisher(make_producer(kafka_settings, "communities"), "communities"),
        rt.indexer,
        kafka_settings,
    )
    run_loop(community, idle_timeout_s=3)
    assert community.stats.community_runs >= 1
    assert community.stats.community_runs < len(docs)  # debounced: far fewer runs than updates
    assert rt.store.community_revision() == rt.store.graph_revision()
    answer = rt.engine.query("Who leads the team that owns the service affected by INC-2041?")
    assert "Dana Whitlock" in answer.answer

    # the extraction group committed everything: a new member of the same group gets nothing
    again = ExtractWorker(
        make_consumer(kafka_settings, group, "extract"),
        EventPublisher(make_producer(kafka_settings, "extract"), "extract"),
        rt.indexer,
        kafka_settings,
    )
    assert run_loop(again, idle_timeout_s=6) == 0


@pytest.mark.postgres
def test_poison_and_unknown_documents_go_to_the_dlt(kafka_settings, pg_runtime):
    producer = make_producer(kafka_settings, "test")
    producer.produce(
        kafka_settings.topic_ingested, key=b"bad", value=b"{not json", headers=[("event-type", b"kg.document.ingested")]
    )
    producer.flush(10)
    from graphrag_kb.chunking import make_document

    ghost = make_document("---\nid: ghost\n---\n# Ghost\n\nNothing.\n")
    DocumentPublisher(make_producer(kafka_settings, "api"), kafka_settings).publish_ingested(ghost)
    worker = ExtractWorker(
        make_consumer(kafka_settings, unique("kg-extract"), "extract"),
        EventPublisher(make_producer(kafka_settings, "extract"), "extract"),
        pg_runtime.indexer,
        kafka_settings,
    )
    assert run_loop(worker, max_messages=2, idle_timeout_s=30) == 2
    dead = drain(kafka_settings, kafka_settings.topic_ingested_dlt, 2)
    classes = sorted(header_map(m.headers())["dlt-error-class"] for m in dead)
    assert classes == ["LookupError", "SchemaError"]
    for msg in dead:
        meta = header_map(msg.headers())
        assert meta["dlt-original-topic"] == kafka_settings.topic_ingested and meta["dlt-original-offset"].isdigit()


@pytest.mark.postgres
def test_record_is_redelivered_when_the_worker_dies_before_committing(kafka_settings, pg_runtime):
    rt = pg_runtime
    doc = corpus_docs()[0]
    rt.store.upsert_document(doc)
    DocumentPublisher(make_producer(kafka_settings, "api"), kafka_settings).publish_ingested(doc)
    group = unique("kg-extract")

    class Crash(BaseException):
        pass

    def crash(doc_id):
        raise Crash()

    original = rt.indexer.index_document
    rt.indexer.index_document = crash
    dying = ExtractWorker(
        make_consumer(kafka_settings, group, "extract"),
        EventPublisher(make_producer(kafka_settings, "extract"), "extract"),
        rt.indexer,
        kafka_settings,
    )
    with pytest.raises(Crash):
        run_loop(dying, max_messages=1, idle_timeout_s=30)
    rt.indexer.index_document = original
    survivor = ExtractWorker(
        make_consumer(kafka_settings, group, "extract"),
        EventPublisher(make_producer(kafka_settings, "extract"), "extract"),
        rt.indexer,
        kafka_settings,
    )
    assert run_loop(survivor, max_messages=1, idle_timeout_s=30) == 1
    assert survivor.stats.processed == 1
    assert rt.store.get_document(doc.doc_id).indexed_hash == doc.content_hash


def test_waiting_for_an_outage_neither_loses_nor_repeats_records(kafka_settings, fresh_runtime):
    """Pause, poll, seek and resume on the real client: the store is away for a while in mid-stream."""
    rt = fresh_runtime()
    docs = corpus_docs()[:12]  # on all three partitions
    publisher = DocumentPublisher(make_producer(kafka_settings, "api"), kafka_settings)
    for doc in docs:
        rt.store.upsert_document(doc)
        publisher.publish_ingested(doc)
    index, calls = rt.indexer.index_document, []

    def away_for_a_while(doc_id):
        calls.append(doc_id)
        if 3 <= len(calls) < 9:
            raise ConnectionError("database unavailable")
        return index(doc_id)

    rt.indexer.index_document = away_for_a_while
    group = unique("kg-extract")
    worker = ExtractWorker(
        make_consumer(kafka_settings, group, "extract"),
        EventPublisher(make_producer(kafka_settings, "extract"), "extract"),
        rt.indexer,
        kafka_settings,
    )
    assert run_loop(worker, max_messages=len(docs), idle_timeout_s=30) == len(docs)
    assert worker.stats.processed == len(docs) and worker.stats.outage_waits == 6
    assert worker.stats.dead_lettered == 0
    assert sorted(dict.fromkeys(calls)) == sorted(d.doc_id for d in docs) and len(calls) == len(docs) + 6
    assert all(d.indexed_hash == d.content_hash for d in rt.store.list_documents())
