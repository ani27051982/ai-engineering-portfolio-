# Author: Animesh Kumar Dubey

"""The whole platform for real: PostgreSQL (pgvector), Redis and a Kafka broker.

    DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/docqa \\
    REDIS_URL=redis://localhost:6379/5 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \\
        python -m pytest -m "postgres and redis and kafka"

Upload through the API (Kafka mode), the worker ingests into Postgres, /ask answers with
citations from the pg retrieval mode, the repeat is a Redis cache hit, a second upload
invalidates it, and the analytics consumer stores the question events in Postgres.
Own schema, own Redis key prefix, own topics and consumer groups; all removed afterwards.
"""

import json
import os
import uuid

import pytest
from fastapi.testclient import TestClient

from docqa.api import create_app
from docqa.events.analytics import AnalyticsConsumer
from docqa.events.clients import EventClients
from docqa.events.kafka import ensure_topics, make_consumer, topic_specs
from docqa.pgstore import PgStore
from docqa.service import DocQA
from tests.conftest import API_KEY, DATABASE_URL, REDIS_URL, SAMPLE_DIR, drop_schema, \
    new_schema, pg_settings
from tests.test_kafka_integration import RunningWorker, read_topic, wait_for_status

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
pytestmark = [
    pytest.mark.postgres, pytest.mark.redis, pytest.mark.kafka,
    pytest.mark.skipif(not (DATABASE_URL and REDIS_URL and BOOTSTRAP),
                       reason="needs DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS"),
]
HEADERS = {"X-API-Key": API_KEY}
QUESTION = {"question": "What is the hotel limit per night in Paris?"}


@pytest.fixture
def stack(tmp_path):
    confluent_kafka = pytest.importorskip("confluent_kafka")
    from confluent_kafka.admin import AdminClient

    run = uuid.uuid4().hex[:10]
    schema = new_schema()
    settings = pg_settings(
        tmp_path, schema, api_key=API_KEY, ingest_mode="kafka",
        kafka_bootstrap_servers=BOOTSTRAP, blob_dir=tmp_path / "blobs",
        kafka_client_id=f"docqa-it-{run}",
        topic_uploaded=f"it-{run}.document.uploaded",
        topic_ingested=f"it-{run}.document.ingested",
        topic_dead_letter=f"it-{run}.document.uploaded.dlt",
        topic_questions=f"it-{run}.question.answered",
        ingest_group_id=f"it-{run}-ingest", analytics_group_id=f"it-{run}-analytics",
        publish_timeout_s=20.0, retry_backoff_ms=50,
        redis_url=REDIS_URL, redis_prefix=f"docqa:test:{run}:",
    )
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 10000})
    try:
        admin.list_topics(timeout=10)
    except confluent_kafka.KafkaException as exc:
        pytest.fail(f"no Kafka broker at {BOOTSTRAP}: {exc}")
    ensure_topics(settings, timeout_s=30)
    events = EventClients.from_settings(settings)
    qa = DocQA(settings)
    client = TestClient(create_app(settings, qa, events))
    yield settings, client, events, qa
    events.close(5)
    qa.cache.delete_prefix()
    qa.close()
    drop_schema(schema)
    for future in admin.delete_topics([s.name for s in topic_specs(settings)],
                                      operation_timeout=10).values():
        try:
            future.result(timeout=15)
        except Exception:  # noqa: BLE001 - cleanup is best effort
            pass


def _upload(client, path):
    response = client.post("/documents", files={"file": (path.name, path.read_bytes())},
                           headers=HEADERS)
    assert response.status_code == 202, response.text
    return response.json()["id"]


def test_upload_ingest_into_postgres_answer_from_pg_mode_and_cache(stack):
    settings, client, events, qa = stack
    worker = RunningWorker(settings)  # its own DocQA: a second pool on the same schema
    try:
        doc_id = _upload(client, SAMPLE_DIR / "travel-expense-policy.pdf")
        doc = wait_for_status(client, doc_id, worker)
        assert doc["status"] == "ingested" and doc["chunks"] == 9
        # the upload travelled through Postgres, not a shared folder
        assert not settings.blob_dir.exists()
        with qa.store.pool.connection() as conn:
            assert conn.execute("SELECT count(*) FROM upload_blobs").fetchone()[0] == 1
        assert qa.cache.corpus_revision() == 1  # bumped by the worker process

        first = client.post("/ask", json=QUESTION)
        second = client.post("/ask", json=QUESTION)
        assert first.status_code == 200 and first.headers["X-Cache"] == "miss"
        assert second.headers["X-Cache"] == "hit" and second.json() == first.json()
        body = first.json()
        assert body["mode"] == "pg" and not body["refused"]
        assert body["citations"][0]["doc_id"] == doc_id and body["citations"][0]["page"] == 2
        assert body["sources"][0]["fts"]["rank"] >= 1

        # a second document changes the corpus: the cached answer is no longer used
        other = _upload(client, SAMPLE_DIR / "office-guide.md")
        assert wait_for_status(client, other, worker)["status"] == "ingested"
        assert qa.cache.corpus_revision() == 2
        third = client.post("/ask", json=QUESTION)
        assert third.headers["X-Cache"] == "miss"
        assert third.json()["citations"] == body["citations"]
    finally:
        stats = worker.stop()
    assert stats.ingested == 2 and stats.committed == 2

    # analytics: three question.answered events, stored once each in Postgres
    events.close(10)
    records = [json.loads(m.value()) for m in read_topic(settings, settings.topic_questions, 3)]
    assert [r["cache_hit"] for r in records] == [False, True, False]
    assert {r["mode"] for r in records} == {"pg"}
    sink = PgStore(settings.database_url, settings.db_schema, max_size=1)
    try:
        consumer = AnalyticsConsumer(
            make_consumer(settings, settings.analytics_group_id, "analytics"),
            settings.topic_questions, settings.topic_ingested, sink=sink)
        summary = consumer.run(max_messages=5, idle_timeout_s=20)
        assert summary["questions"] == 3 and summary["stored_in_postgres"] == 3
        [day] = sink.question_daily()
        assert day["questions"] == 3 and day["cache_hits"] == 1 and day["refused"] == 0
    finally:
        sink.close()
