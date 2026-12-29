# Tests for event schemas, Kafka configs, publishers and the extract and
# community workers.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
from dataclasses import replace

import psycopg
import pytest
from confluent_kafka import KafkaError, KafkaException

from graphrag_kb import indexer as indexer_mod
from graphrag_kb.chunking import make_document
from graphrag_kb.events.kafka import consumer_config, producer_config, topic_specs
from graphrag_kb.events.memory import FakeConsumer, FakeProducer, InMemoryBroker
from graphrag_kb.events.publisher import DocumentPublisher, EventPublisher, PublishError
from graphrag_kb.events.schemas import SchemaError, decode, encode, header_map, new_event, validate
from graphrag_kb.events.worker import CommunityWorker, ExtractWorker, backoff_ms, run_loop
from graphrag_kb.llm.base import LLMError

from .conftest import corpus_docs, offline_settings

SETTINGS = offline_settings(
    kafka_bootstrap_servers="memory:9092",
    kafka_max_attempts=3,
    kafka_backoff_ms=10,
    community_debounce_s=5.0,
    community_max_wait_s=30.0,
)


def ingested(doc_id: str = "team-payments", content_hash: str = "a" * 64) -> dict:
    return new_event("kg.document.ingested", doc_id=doc_id, content_hash=content_hash, title="t", source="s")


def test_schemas_validate_and_reject():
    validate("kg.document.ingested", ingested())
    with pytest.raises(SchemaError):
        validate("kg.document.ingested", {**ingested(), "content_hash": "short"})
    with pytest.raises(SchemaError):
        validate("kg.graph.updated", {"event_type": "kg.graph.updated"})


def test_encode_decode_round_trip_with_headers():
    value, headers = encode("kg.document.ingested", ingested(), producer="graphrag-api", correlation_id="c1")
    meta = header_map(headers)
    assert meta["event-type"] == "kg.document.ingested" and meta["correlation-id"] == "c1"
    assert decode("kg.document.ingested", value, headers)["doc_id"] == "team-payments"
    with pytest.raises(SchemaError):
        decode("kg.document.ingested", b"{not json", headers)
    with pytest.raises(SchemaError):
        decode("kg.graph.updated", value, headers)


def test_client_configs():
    p = producer_config(SETTINGS, "api")
    assert p["acks"] == "all" and p["enable.idempotence"] is True
    c = consumer_config(SETTINGS, "kg-extract", "extract")
    assert c["enable.auto.commit"] is False and c["group.id"] == "kg-extract"
    assert [t.name for t in topic_specs(SETTINGS)] == [
        "kg.document.ingested",
        "kg.document.ingested.dlt",
        "kg.graph.updated",
        "kg.graph.updated.dlt",
    ]


def test_backoff_is_capped():
    assert [backoff_ms(a, 500, 3000) for a in (1, 2, 3, 4)] == [500, 1000, 2000, 3000]


def test_document_publisher_keys_by_doc_id():
    broker = InMemoryBroker()
    doc = corpus_docs()[0]
    ack = DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(doc, correlation_id="r1")
    (msg,) = broker.messages("kg.document.ingested")
    assert msg.key() == doc.doc_id.encode() and ack["offset"] == 0
    assert json.loads(msg.value())["content_hash"] == doc.content_hash


def test_publish_failure_raises():
    with pytest.raises(PublishError):
        EventPublisher(FakeProducer(InMemoryBroker(), fail=True), "api", 0.2).publish(
            "kg.document.ingested", "k", "kg.document.ingested", ingested()
        )


def _extract_worker(fresh_runtime, broker, sleeps=None):
    rt = fresh_runtime()
    worker = ExtractWorker(
        FakeConsumer(broker, "kg-extract"),
        EventPublisher(FakeProducer(broker), "extract"),
        rt.indexer,
        SETTINGS,
        sleep=(sleeps.append if sleeps is not None else lambda s: None),
    )
    return rt, worker


def test_extract_worker_indexes_publishes_then_commits(fresh_runtime):
    broker = InMemoryBroker()
    rt, worker = _extract_worker(fresh_runtime, broker)
    publisher = DocumentPublisher(FakeProducer(broker), SETTINGS)
    for doc in corpus_docs()[:5]:
        rt.store.upsert_document(doc)
        publisher.publish_ingested(doc)
    handled = run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    assert handled == 5 and worker.stats.processed == 5 and worker.stats.dead_lettered == 0
    assert rt.store.stats()["documents"] == 5 and rt.store.graph_revision() == 5
    updates = broker.messages("kg.graph.updated")
    assert len(updates) == 5 and all(m.key() == b"graph" for m in updates)
    assert worker.consumer.lag() == 0 and worker.consumer.closed


def test_replayed_record_is_harmless(fresh_runtime):
    broker = InMemoryBroker()
    rt, worker = _extract_worker(fresh_runtime, broker)
    doc = corpus_docs()[0]
    rt.store.upsert_document(doc)
    pub = DocumentPublisher(FakeProducer(broker), SETTINGS)
    pub.publish_ingested(doc)
    pub.publish_ingested(doc)
    run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    runs = rt.store.runs(5)
    assert [r.docs_extracted for r in runs] == [0, 1]


def test_poison_record_goes_to_dlt_without_retries(fresh_runtime):
    broker = InMemoryBroker()
    _, worker = _extract_worker(fresh_runtime, broker)
    broker.append("kg.document.ingested", b"x", b"{broken", [("event-type", b"kg.document.ingested")])
    run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    (dead,) = broker.messages("kg.document.ingested.dlt")
    meta = header_map(dead.headers())
    assert meta["dlt-error-class"] == "SchemaError" and meta["dlt-attempts"] == "1"
    assert meta["dlt-original-topic"] == "kg.document.ingested" and dead.value() == b"{broken"
    assert worker.consumer.lag() == 0


def test_unknown_document_is_dead_lettered(fresh_runtime):
    broker = InMemoryBroker()
    _, worker = _extract_worker(fresh_runtime, broker)
    DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(make_document("---\nid: ghost\n---\n# G\n\nx."))
    run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    (dead,) = broker.messages("kg.document.ingested.dlt")
    assert header_map(dead.headers())["dlt-error-class"] == "LookupError"


def test_errors_of_a_record_are_retried_with_backoff_then_dead_lettered(fresh_runtime):
    broker = InMemoryBroker()
    sleeps: list[float] = []
    rt, worker = _extract_worker(fresh_runtime, broker, sleeps)
    doc = corpus_docs()[0]
    rt.store.upsert_document(doc)
    calls = {"n": 0}

    def broken(doc_id):
        calls["n"] += 1
        raise RuntimeError("cannot index this one")

    rt.indexer.index_document = broken
    DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(doc)
    run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    assert calls["n"] == 3 and sleeps == [0.01, 0.02]
    (dead,) = broker.messages("kg.document.ingested.dlt")
    meta = header_map(dead.headers())
    assert meta["dlt-attempts"] == "3" and "cannot index this one" in meta["dlt-error-message"]
    assert not broker.messages("kg.graph.updated")


@pytest.mark.parametrize(
    "outage",
    [
        psycopg.OperationalError("connection refused"),
        ConnectionError("database unavailable"),
        psycopg.errors.AdminShutdown("terminating connection due to administrator command"),
    ],
)
def test_an_outage_uses_up_no_attempt_and_nothing_is_dead_lettered(fresh_runtime, outage):
    broker = InMemoryBroker()
    sleeps: list[float] = []
    rt, worker = _extract_worker(fresh_runtime, broker, sleeps)
    docs = corpus_docs()[:2]
    publisher = DocumentPublisher(FakeProducer(broker), SETTINGS)
    for doc in docs:
        rt.store.upsert_document(doc)
        publisher.publish_ingested(doc)
    index, calls = rt.indexer.index_document, {"n": 0}

    def away(doc_id):
        calls["n"] += 1
        if calls["n"] <= 10:
            raise outage
        return index(doc_id)

    rt.indexer.index_document = away
    assert run_loop(worker, idle_timeout_s=0, poll_timeout_s=0) == 2
    assert worker.stats.processed == 2 and worker.stats.outage_waits == 10 and worker.stats.retried == 0
    assert not broker.messages("kg.document.ingested.dlt") and worker.consumer.lag() == 0
    assert not worker.consumer.paused and max(sleeps) <= 1.0  # polls at least every second
    assert all(d.indexed_hash == d.content_hash for d in rt.store.list_documents())


def test_a_statement_the_database_can_never_run_is_not_an_outage(fresh_runtime):
    broker = InMemoryBroker()
    rt, worker = _extract_worker(fresh_runtime, broker)
    doc = corpus_docs()[0]
    rt.store.upsert_document(doc)

    def too_large(doc_id):
        raise psycopg.errors.ProgramLimitExceeded("index row size exceeds maximum")  # an OperationalError too

    rt.indexer.index_document = too_large
    DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(doc)
    run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    assert len(broker.messages("kg.document.ingested.dlt")) == 1 and worker.consumer.lag() == 0


def test_a_model_outage_does_not_block_the_partition_for_ever(fresh_runtime):
    broker = InMemoryBroker()
    rt, worker = _extract_worker(fresh_runtime, broker)
    clock = FakeClock()
    worker.clock = clock
    worker.sleep = lambda s: setattr(clock, "t", clock.t + s)
    worker.settings = replace(SETTINGS, kafka_backoff_ms=60_000, kafka_backoff_max_ms=600_000)
    doc = corpus_docs()[0]
    rt.store.upsert_document(doc)

    def overloaded(doc_id):
        raise LLMError("HTTP 529", transient=True)

    rt.indexer.index_document = overloaded
    DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(doc)
    run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    assert 3600 <= clock.t <= 3600 + 3 * 600
    assert len(broker.messages("kg.document.ingested.dlt")) == 1


def test_stopping_during_an_outage_leaves_the_record_uncommitted(fresh_runtime):
    broker = InMemoryBroker()
    rt, worker = _extract_worker(fresh_runtime, broker)
    doc = corpus_docs()[0]
    rt.store.upsert_document(doc)
    stop = {"now": False}

    def away(doc_id):
        raise ConnectionError("database unavailable")

    rt.indexer.index_document = away
    worker.sleep = lambda s: stop.update(now=True)
    DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(doc)
    run_loop(worker, poll_timeout_s=0, should_stop=lambda: stop["now"])
    assert worker.consumer.lag() == 1 and worker.consumer.closed
    assert not broker.messages("kg.document.ingested.dlt")


def test_a_record_of_a_partition_assigned_during_a_wait_is_not_lost(fresh_runtime):
    broker = InMemoryBroker()
    _, worker = _extract_worker(fresh_runtime, broker)
    worker.start()
    (topic, partition), _ = next(iter(worker.consumer.position.items()))
    del worker.consumer.position[(topic, partition)]
    broker.logs[(topic, partition)].append(broker.append("elsewhere", b"k", b"{}", None))
    late = broker.logs[(topic, partition)][0]
    late._topic, late._partition = topic, partition
    worker._poll_paused()
    worker.consumer.position[(topic, partition)] = 0  # assigned now, not paused yet
    worker.consumer.assignment = lambda: []
    worker._poll_paused()
    assert worker.consumer.position[(topic, partition)] == 0 and (topic, partition) in worker.consumer.paused


def test_a_failed_commit_does_not_stop_the_worker(fresh_runtime):
    broker = InMemoryBroker()
    rt, worker = _extract_worker(fresh_runtime, broker)
    doc = corpus_docs()[0]
    rt.store.upsert_document(doc)
    DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(doc)

    def commit(message=None, asynchronous=True):
        raise KafkaException(KafkaError(KafkaError.ILLEGAL_GENERATION))

    worker.consumer.commit = commit
    assert run_loop(worker, idle_timeout_s=0, poll_timeout_s=0) == 1
    assert worker.stats.processed == 1 and worker.stats.committed == 0


def test_a_retry_after_the_graph_rebuild_failed_puts_the_document_into_the_graph(fresh_runtime, monkeypatch):
    broker = InMemoryBroker()
    rt, worker = _extract_worker(fresh_runtime, broker)
    doc = make_document("---\nid: team-x\ntype: team\nentity: Xenon\n---\n# X\n\nThe Xenon team is led by Ana Diaz.\n")
    rt.store.upsert_document(doc)
    DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(doc)
    real, calls = indexer_mod.resolve, {"n": 0}

    def once(*args):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("the rebuild failed")
        return real(*args)

    monkeypatch.setattr(indexer_mod, "resolve", once)
    run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    assert worker.stats.processed == 1 and worker.stats.retried == 1
    assert "Xenon" in {e.name for e in rt.store.entities()}


def test_no_commit_when_the_worker_crashes_before_the_db_write(fresh_runtime):
    broker = InMemoryBroker()
    rt, worker = _extract_worker(fresh_runtime, broker)
    doc = corpus_docs()[0]
    rt.store.upsert_document(doc)
    DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(doc)

    class Crash(BaseException):
        pass

    def crash(doc_id):
        raise Crash()

    rt.indexer.index_document = crash
    with pytest.raises(Crash):
        run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    assert (
        broker.committed.get(("kg-extract", "kg.document.ingested", broker.partition_for(doc.doc_id.encode())), 0) == 0
    )


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


def _graph_updated(rev: int) -> dict:
    return new_event("kg.graph.updated", graph_revision=rev, doc_id="team-payments")


def test_community_worker_debounces_a_burst(fresh_runtime):
    broker = InMemoryBroker()
    rt = fresh_runtime()
    for doc in corpus_docs()[:4]:
        rt.store.upsert_document(doc)
        rt.indexer.index_document(doc.doc_id)
    assert rt.store.community_revision() < rt.store.graph_revision()
    clock = FakeClock()
    worker = CommunityWorker(
        FakeConsumer(broker, "kg-communities"),
        EventPublisher(FakeProducer(broker), "c"),
        rt.indexer,
        SETTINGS,
        clock=clock,
    )
    pub = EventPublisher(FakeProducer(broker), "x")
    worker.start()
    for rev in range(1, 5):
        pub.publish("kg.graph.updated", "graph", "kg.graph.updated", _graph_updated(rev))
        worker.observe(worker.consumer.poll(0))
        clock.t += 1.0
        assert not worker.due()
    clock.t += 5.0
    assert worker.due()
    assert worker.flush() == "rebuilt"
    assert worker.stats.community_runs == 1 and worker.consumer.lag() == 0
    assert rt.store.community_revision() == rt.store.graph_revision()
    pub.publish("kg.graph.updated", "graph", "kg.graph.updated", _graph_updated(4))
    worker.observe(worker.consumer.poll(0))
    assert worker.flush() == "skipped"  # communities are already at the current graph revision


def test_community_worker_max_wait(fresh_runtime):
    rt = fresh_runtime()
    broker = InMemoryBroker()
    clock = FakeClock()
    worker = CommunityWorker(
        FakeConsumer(broker, "g"), EventPublisher(FakeProducer(broker), "c"), rt.indexer, SETTINGS, clock=clock
    )
    worker.start()
    pub = EventPublisher(FakeProducer(broker), "x")
    for _ in range(40):
        pub.publish("kg.graph.updated", "graph", "kg.graph.updated", _graph_updated(1))
        worker.observe(worker.consumer.poll(0))
        clock.t += 1.0
        if worker.due():
            break
    assert clock.t <= 31 and worker.due()


def test_community_worker_dead_letters_bad_records_and_failures(fresh_runtime):
    rt = fresh_runtime()
    rt.store.upsert_document(corpus_docs()[0])
    rt.indexer.index_document(corpus_docs()[0].doc_id)
    broker = InMemoryBroker()
    worker = CommunityWorker(
        FakeConsumer(broker, "g"), EventPublisher(FakeProducer(broker), "c"), rt.indexer, SETTINGS, sleep=lambda s: None
    )
    worker.start()
    broker.append("kg.graph.updated", b"graph", b"[]", [])
    worker.observe(worker.consumer.poll(0))
    assert len(broker.messages("kg.graph.updated.dlt")) == 1 and not worker.pending

    def boom(run=None):
        raise RuntimeError("louvain exploded")

    rt.indexer.rebuild_communities = boom
    EventPublisher(FakeProducer(broker), "x").publish(
        "kg.graph.updated", "graph", "kg.graph.updated", _graph_updated(1)
    )
    worker.observe(worker.consumer.poll(0))
    assert worker.flush() == "dlt"
    assert len(broker.messages("kg.graph.updated.dlt")) == 2 and worker.consumer.lag() == 0


def test_community_worker_waits_for_the_database(fresh_runtime):
    rt = fresh_runtime()
    rt.store.upsert_document(corpus_docs()[0])
    rt.indexer.index_document(corpus_docs()[0].doc_id)
    broker = InMemoryBroker()
    worker = CommunityWorker(
        FakeConsumer(broker, "g"), EventPublisher(FakeProducer(broker), "c"), rt.indexer, SETTINGS, sleep=lambda s: None
    )
    worker.start()
    rebuild, calls = rt.indexer.rebuild_communities, {"n": 0}

    def away(run=None):
        calls["n"] += 1
        if calls["n"] <= 10:
            raise psycopg.OperationalError("connection refused")
        return rebuild()

    rt.indexer.rebuild_communities = away
    EventPublisher(FakeProducer(broker), "x").publish(
        "kg.graph.updated", "graph", "kg.graph.updated", _graph_updated(1)
    )
    worker.observe(worker.consumer.poll(0))
    assert worker.flush() == "rebuilt" and worker.consumer.lag() == 0
    assert not broker.messages("kg.graph.updated.dlt")


def test_a_dead_letter_that_is_too_large_is_sent_without_its_value(fresh_runtime):
    """The added headers can push a record over the broker's limit; waiting would block the partition."""
    broker = InMemoryBroker()
    _, worker = _extract_worker(fresh_runtime, broker)
    produce, sent = worker.publisher.producer.produce, []

    def limited(topic, key=None, value=None, headers=None, on_delivery=None):
        sent.append(topic)
        if len(value) > 1000 and len(sent) == 1:
            raise KafkaException(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))
        if len(value) > 1000:
            worker.publisher.producer._pending.append((on_delivery, KafkaError(KafkaError.MSG_SIZE_TOO_LARGE), None))
            return
        produce(topic, key=key, value=value, headers=headers, on_delivery=on_delivery)

    worker.publisher.producer.produce = limited
    for _ in range(2):  # refused by the client, then by the broker
        broker.append("kg.document.ingested", b"k", b"x" * 2000, None)
    run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    dead = broker.messages("kg.document.ingested.dlt")
    assert len(dead) == 2 and worker.consumer.lag() == 0 and worker.stats.outage_waits == 0
    meta = header_map(dead[0].headers())
    assert dead[0].value() == b"" and meta["dlt-value-omitted"] == "2000 bytes" and meta["dlt-original-offset"] == "0"


def test_a_partition_that_moved_away_during_a_wait_is_read_when_it_comes_back(fresh_runtime):
    """The client keeps a partition paused while another member has it: without a resume after its
    return, a worker with no other traffic would never read it again."""
    broker = InMemoryBroker()
    rt, worker = _extract_worker(fresh_runtime, broker)
    doc = corpus_docs()[0]
    rt.store.upsert_document(doc)
    worker.start()
    worker.wait(1.0)
    home = ("kg.document.ingested", broker.partition_for(doc.doc_id.encode()))
    offset = worker.consumer.position.pop(home)
    worker.resume()  # the outage ended while another member had the partition
    worker.start = lambda: worker.consumer.position.update({home: offset})  # it comes back
    DocumentPublisher(FakeProducer(broker), SETTINGS).publish_ingested(doc)
    assert run_loop(worker, idle_timeout_s=0, poll_timeout_s=0) == 1
    assert worker.stats.processed == 1 and not worker.paused and not worker.consumer.paused


@pytest.mark.parametrize(
    ("value", "headers"), [(b"[" * 200_000, []), (b"{}", [("blob", b"x" * 5000)])], ids=["nesting", "headers"]
)
def test_no_record_can_stop_the_worker_for_ever(fresh_runtime, value, headers):
    """A worker that ends on a record reads it again after its restart: the partition is blocked."""
    broker = InMemoryBroker()
    _, worker = _extract_worker(fresh_runtime, broker)
    produce = worker.publisher.producer.produce

    def limited(topic, key=None, value=None, headers=None, on_delivery=None):
        if sum(len(v or b"") for v in (key, value, *(h[1] for h in headers))) > 5000:
            raise KafkaException(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))
        produce(topic, key=key, value=value, headers=headers, on_delivery=on_delivery)

    worker.publisher.producer.produce = limited
    broker.append("kg.document.ingested", b"k", value, headers)
    run_loop(worker, idle_timeout_s=0, poll_timeout_s=0)
    (dead,) = broker.messages("kg.document.ingested.dlt")
    meta = header_map(dead.headers())
    assert meta["dlt-error-class"] == "SchemaError" and meta["dlt-original-offset"] == "0"
    assert worker.consumer.lag() == 0
