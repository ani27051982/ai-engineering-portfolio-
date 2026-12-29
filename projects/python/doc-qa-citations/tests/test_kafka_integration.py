# Author: Animesh Kumar Dubey

"""Against a real broker: skipped unless KAFKA_BOOTSTRAP_SERVERS is set.

    KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m pytest -m kafka

Every test creates its own topics and consumer groups (a random suffix), so reruns on
the same broker do not see each other's records.
"""

import json
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from docqa.api import create_app
from docqa.config import Settings
from docqa.events.clients import EventClients
from docqa.events.codec import headers_to_dict
from docqa.events.kafka import ensure_topics, make_consumer, make_producer, topic_specs
from docqa.events.worker import IngestWorker
from docqa.service import DocQA
from tests.conftest import API_KEY, SAMPLE_DIR, make_settings

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
pytestmark = [
    pytest.mark.kafka,
    pytest.mark.skipif(not BOOTSTRAP, reason="KAFKA_BOOTSTRAP_SERVERS is not set"),
]
HEADERS = {"X-API-Key": API_KEY}
PDF = SAMPLE_DIR / "travel-expense-policy.pdf"
CORRUPT_PDF = b"%PDF-1.4\n1 0 obj << /Type /Catalog >> broken beyond repair"
TIMEOUT_S = 60


@pytest.fixture
def live(tmp_path):
    confluent_kafka = pytest.importorskip("confluent_kafka")
    from confluent_kafka.admin import AdminClient

    run = uuid.uuid4().hex[:10]
    settings = make_settings(
        tmp_path, api_key=API_KEY, ingest_mode="kafka", kafka_bootstrap_servers=BOOTSTRAP,
        blob_dir=tmp_path / "blobs", kafka_client_id=f"docqa-it-{run}",
        topic_uploaded=f"it-{run}.document.uploaded",
        topic_ingested=f"it-{run}.document.ingested",
        topic_dead_letter=f"it-{run}.document.uploaded.dlt",
        topic_questions=f"it-{run}.question.answered",
        ingest_group_id=f"it-{run}-ingest", analytics_group_id=f"it-{run}-analytics",
        publish_timeout_s=20.0, retry_backoff_ms=50,
    )
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 10000})
    try:
        admin.list_topics(timeout=10)  # fail fast when nothing listens
    except confluent_kafka.KafkaException as exc:
        pytest.fail(f"no Kafka broker at {BOOTSTRAP}: {exc}")
    ensure_topics(settings, timeout_s=30)
    events = EventClients.from_settings(settings)
    client = TestClient(create_app(settings, DocQA(settings), events))
    yield settings, client, events
    events.close(5)
    for future in admin.delete_topics([s.name for s in topic_specs(settings)],
                                      operation_timeout=10).values():
        try:
            future.result(timeout=15)
        except Exception:  # noqa: BLE001 - cleanup is best effort
            pass


class RunningWorker:
    """The worker in a background thread, like `python -m docqa worker`."""

    def __init__(self, settings: Settings) -> None:
        self.worker = IngestWorker(settings, DocQA(settings),
                                   make_consumer(settings, settings.ingest_group_id, "worker"),
                                   make_producer(settings, "worker"))
        self.error: BaseException | None = None
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self) -> None:
        try:
            self.worker.run(stats_interval_s=3600)
        except BaseException as exc:  # noqa: BLE001 - reported by stop()
            self.error = exc

    def stop(self):
        self.worker.stop()
        self.thread.join(timeout=30)
        assert not self.thread.is_alive(), "worker did not shut down"
        if self.error:
            raise self.error
        return self.worker.stats


def wait_for_status(client: TestClient, doc_id: str, worker: RunningWorker) -> dict:
    deadline = time.monotonic() + TIMEOUT_S
    while time.monotonic() < deadline:
        body = client.get(f"/documents/{doc_id}").json()
        if body["status"] != "queued":
            return body
        if worker.error:
            raise worker.error
        time.sleep(0.25)
    pytest.fail(f"document {doc_id} still queued after {TIMEOUT_S}s")


def read_topic(settings: Settings, topic: str, expected: int) -> list:
    """Read a topic from the beginning with a fresh consumer group."""
    group = f"{settings.ingest_group_id}-reader-{uuid.uuid4().hex[:6]}"
    consumer = make_consumer(replace(settings, kafka_client_id="docqa-it-reader"), group,
                             "reader")
    consumer.subscribe([topic])
    records = []
    deadline = time.monotonic() + TIMEOUT_S
    try:
        while len(records) < expected and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is not None and msg.error() is None:
                records.append(msg)
    finally:
        consumer.close()
    assert len(records) >= expected, f"read {len(records)} of {expected} records from {topic}"
    return records


def test_upload_is_ingested_by_the_worker_and_answered(live):
    settings, client, events = live
    worker = RunningWorker(settings)
    response = client.post("/documents", files={"file": (PDF.name, PDF.read_bytes())},
                           headers={**HEADERS, "X-Request-ID": "it-upload-1"})
    assert response.status_code == 202, response.text
    doc_id = response.json()["id"]

    doc = wait_for_status(client, doc_id, worker)
    stats = worker.stop()
    assert doc["status"] == "ingested" and doc["title"] == "Travel and Expense Policy"
    assert stats.ingested == 1 and stats.committed == 1 and stats.dead_lettered == 0

    [ingested] = read_topic(settings, settings.topic_ingested, 1)
    assert ingested.key() == doc_id.encode()
    assert json.loads(ingested.value())["chunks"] == doc["chunks"]
    assert headers_to_dict(ingested.headers())["correlation-id"] == "it-upload-1"

    answer = client.post("/ask", json={"question": "What is the hotel limit per night in Paris?"})
    assert answer.status_code == 200
    body = answer.json()
    assert not body["refused"] and body["citations"][0]["doc_id"] == doc_id

    events.close(10)  # flush the analytics producer
    [question] = read_topic(settings, settings.topic_questions, 1)
    event = json.loads(question.value())
    assert event["refused"] is False and event["top_source"]["doc_id"] == doc_id
    assert headers_to_dict(question.headers())["schema-version"] == "1"


def test_restarted_worker_resumes_from_the_committed_offset(live):
    settings, client, _ = live
    first = RunningWorker(settings)
    a = client.post("/documents", files={"file": (PDF.name, PDF.read_bytes())},
                    headers=HEADERS).json()["id"]
    assert wait_for_status(client, a, first)["status"] == "ingested"
    first.stop()

    other = SAMPLE_DIR / "office-guide.md"
    b = client.post("/documents", files={"file": (other.name, other.read_bytes())},
                    headers=HEADERS).json()["id"]
    second = RunningWorker(settings)
    assert wait_for_status(client, b, second)["status"] == "ingested"
    stats = second.stop()
    assert stats.consumed == 1  # the first record was committed and not delivered again


def test_corrupt_upload_goes_to_the_dead_letter_topic(live):
    settings, client, _ = live
    worker = RunningWorker(settings)
    response = client.post("/documents", files={"file": ("broken.pdf", CORRUPT_PDF)},
                           headers=HEADERS)
    assert response.status_code == 202, response.text
    doc = wait_for_status(client, response.json()["id"], worker)
    stats = worker.stop()
    assert doc["status"] == "failed" and "cannot read PDF" in doc["error"]
    assert stats.dead_lettered == 1 and stats.committed == 1

    [dead] = read_topic(settings, settings.topic_dead_letter, 1)
    headers = headers_to_dict(dead.headers())
    assert headers["dlt-reason"] == "non-retriable"
    assert headers["dlt-error-type"] == "IngestError"
    assert headers["dlt-original-topic"] == settings.topic_uploaded
    assert headers["event-type"] == "document.uploaded"
    assert dead.key() == response.json()["id"].encode()


def test_a_database_outage_is_waited_out_on_a_real_consumer(live):
    settings, client, _ = live
    worker = RunningWorker(settings)
    store, left = worker.worker.qa.store, [5]  # more than KAFKA_MAX_ATTEMPTS
    real = store.start_attempt

    def away(*args, **kwargs):
        if left[0] > 0:
            left[0] -= 1
            raise sqlite3.OperationalError("unable to open database file")
        return real(*args, **kwargs)

    store.start_attempt = away
    ids = [client.post("/documents", files={"file": (name, data)}, headers=HEADERS).json()["id"]
           for name, data in ((PDF.name, PDF.read_bytes()), ("a.txt", b"Parking is free."),
                              ("b.txt", b"Lunch is at noon."))]
    for doc_id in ids:
        assert wait_for_status(client, doc_id, worker)["status"] == "ingested"
    stats = worker.stop()
    assert stats.waits == 5 and stats.dead_lettered == 0
    assert stats.consumed == stats.ingested == stats.committed == 3  # none skipped, none twice
