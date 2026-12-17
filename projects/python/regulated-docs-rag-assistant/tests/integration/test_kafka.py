# Integration tests against a real Kafka 3.9 broker: topic creation, the outbox relay with the
# idempotent producer, the statistics consumer committing after its write, the dead-letter
# topic for poison records, and the full path Postgres outbox -> Kafka -> Postgres read model.
#
# Author: Animesh Kumar Dubey

import json
import os
import uuid

import pytest
from confluent_kafka import Consumer, Producer

from regrag.assistant import Assistant
from regrag.events import KafkaPublisher, OutboxRelay, StatsConsumer, answer_event, ensure_topics, validate_event
from regrag.store import MemoryStore

from ..conftest import offline_settings
from .conftest import kafka_settings, pg_settings

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


def _read_all(k, topic, expected, timeout_s=20.0):
    c = Consumer({"bootstrap.servers": k.bootstrap_servers, "group.id": f"reader-{uuid.uuid4().hex[:6]}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    out, waited = [], 0.0
    while len(out) < expected and waited < timeout_s:
        msg = c.poll(1.0)
        waited += 1.0
        if msg is not None and not msg.error():
            out.append(msg)
    c.close()
    return out


def _audit(n):
    return {"request_id": f"{n:032x}", "created_at": "2026-12-17T10:00:00+00:00", "question_sha256": "a" * 64,
            "as_of": "2026-12-17", "mode": "hybrid", "refused": n % 2 == 0,
            "refusal_reason": "NO_EVIDENCE" if n % 2 == 0 else None, "latency_ms": 1.0, "generator": "g",
            "corpus_version": "v", "citations": [] if n % 2 == 0 else [
                {"doc_id": "complaints-handling", "chunk_id": "complaints-handling:1.3:2:1"}],
            "retrieved": [{"chunk_id": "complaints-handling:1.3:2:1"}]}


def test_relay_and_consumer_end_to_end():
    k = kafka_settings(topic_prefix=f"regrag-py-it-{uuid.uuid4().hex[:6]}")
    assert set(ensure_topics(k)) == set(k.topics)
    assert ensure_topics(k) == []
    store = MemoryStore(keep_outbox=True)
    for n in range(1, 5):
        store.record_answer(_audit(n), answer_event(k.answers_topic, _audit(n)))
    relay = OutboxRelay(store, KafkaPublisher(k))
    assert relay.run_once() == 4 and store.outbox_pending() == 0
    msgs = _read_all(k, k.answers_topic, 4)
    assert [m.key().decode() for m in msgs] == [f"{n:032x}" for n in range(1, 5)]
    for m in msgs:
        validate_event(json.loads(m.value()))
        assert dict(m.headers())["event_type"] == b"answer.recorded"

    # a poison record and a duplicate on the same topic
    p = Producer({"bootstrap.servers": k.bootstrap_servers})
    p.produce(k.answers_topic, key=b"poison", value=b"not json")
    p.produce(k.answers_topic, key=msgs[0].key(), value=msgs[0].value())
    p.flush(10)

    stats_store = MemoryStore()
    stats = StatsConsumer(k, stats_store).run(max_records=6, idle_timeout_s=20)
    assert stats == {"consumed": 6, "applied": 4, "duplicates": 1, "dead_lettered": 1, "retries": 0}
    assert stats_store.doc_stats() == [{"doc_id": "complaints-handling", "answers_citing": 2,
                                        "retrieved_top1": 4, "refusals_top1": 2}]
    dlt = _read_all(k, k.answers_dlt, 1)
    assert dlt[0].key() == b"poison" and dict(dlt[0].headers())["dlt.reason"].startswith(b"invalid")
    # the group committed its offsets: a restarted consumer has nothing left to read
    again = StatsConsumer(k, MemoryStore()).run(idle_timeout_s=5)
    assert again["consumed"] == 0


@pytest.mark.postgres
def test_postgres_outbox_to_kafka_to_read_model(pg_url, pg_schema):
    from regrag.pgstore import PgStore

    k = kafka_settings(topic_prefix=f"regrag-py-it-{uuid.uuid4().hex[:6]}")
    ensure_topics(k)
    s = pg_settings(pg_url, pg_schema, kafka=k)
    store = PgStore(s)
    a = Assistant(s, store=store)
    a.bootstrap()
    answered = a.ask("How long are complaint files kept after the complaint is closed?")
    a.ask("What is a good recipe for banana bread?")
    assert store.doc_stats() == []  # nothing applied in process when Kafka is on
    assert OutboxRelay(store, KafkaPublisher(k)).run_once() == 11  # 9 corpus events + 2 answers
    stats = StatsConsumer(k, store).run(max_records=2, idle_timeout_s=20)
    assert stats["applied"] == 2
    rows = {d["doc_id"]: d for d in store.doc_stats()}
    assert rows["data-retention-policy"]["answers_citing"] == 1
    assert store.refusal_stats() == {"OUT_OF_SCOPE": 1}
    corpus = _read_all(k, k.corpus_topic, 9)
    assert {m.key().decode() for m in corpus} >= {"data-retention-policy", "kyc-cdd-policy"}
    assert answered["request_id"] in {json.loads(m.value())["request_id"] for m in _read_all(k, k.answers_topic, 2)}
    store.close()


def test_offline_settings_do_not_touch_kafka():
    a = Assistant(offline_settings(), store=MemoryStore())
    a.ingest_folder()
    a.ask("How often are critical vendors reviewed?")
    assert not a.events_enabled and a.store.outbox_pending() == 0
    assert os.environ["KAFKA_BOOTSTRAP_SERVERS"]
