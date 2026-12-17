# Author: Animesh Kumar Dubey

"""The Kafka ingestion flow end to end on the in-memory broker, no Kafka needed.

    python -m scripts.kafka_demo

The API (FastAPI TestClient) and the worker are wired exactly as in Kafka mode, but to
docqa.events.memory instead of confluent_kafka. It prints every record that crosses the
bus, so the README's message examples come from this script.
"""

from __future__ import annotations

import json
import logging
import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from docqa.api import create_app
from docqa.config import Settings
from docqa.events.analytics import AnalyticsConsumer
from docqa.events.clients import EventClients
from docqa.events.codec import headers_to_dict
from docqa.events.memory import InMemoryBroker
from docqa.events.publishers import AsyncPublisher, SyncPublisher
from docqa.events.worker import IngestWorker
from docqa.service import DocQA

ROOT = Path(__file__).resolve().parent.parent
PDF = ROOT / "data" / "sample" / "employee-handbook.pdf"
CORRUPT = b"%PDF-1.4\n1 0 obj << /Type /Catalog >> broken beyond repair"


def show_record(msg) -> None:
    value = msg.value()
    try:
        value = json.loads(value)
    except ValueError:
        value = value.decode("utf-8", errors="replace")
    print(json.dumps({"topic": msg.topic(), "partition": msg.partition(),
                      "offset": msg.offset(), "key": msg.key().decode(),
                      "headers": headers_to_dict(msg.headers()), "value": value}, indent=2))


def main() -> None:
    logging.basicConfig(level=logging.WARNING)
    tmp = Path(tempfile.mkdtemp(prefix="docqa-kafka-demo-"))
    settings = Settings(db_path=tmp / "docqa.db", blob_dir=tmp / "blobs", api_key="demo",
                        llm_provider="stub", embeddings_provider="hashing",
                        ingest_mode="kafka", kafka_bootstrap_servers="in-memory",
                        retry_backoff_ms=1)
    broker = InMemoryBroker()
    for topic in (settings.topic_uploaded, settings.topic_ingested, settings.topic_questions):
        broker.create_topic(topic, 3)
    broker.create_topic(settings.topic_dead_letter, 1)
    analytics = AsyncPublisher(broker.producer(), start_thread=False)
    events = EventClients(settings, SyncPublisher(broker.producer()), analytics)
    client = TestClient(create_app(settings, DocQA(settings), events))
    headers = {"X-API-Key": "demo"}

    def run_worker() -> None:
        worker = IngestWorker(settings, DocQA(settings),
                              broker.consumer(settings.ingest_group_id), broker.producer())
        stats = worker.run(idle_timeout_s=0.1, stats_interval_s=3600)
        print("worker stats:", json.dumps(stats.to_dict()))

    print("== POST /documents (Kafka mode)")
    r = client.post("/documents", files={"file": (PDF.name, PDF.read_bytes())},
                    headers={**headers, "X-Request-ID": "req-7f3a"})
    print(r.status_code, json.dumps(r.json()))
    doc_id = r.json()["id"]
    print("== record on", settings.topic_uploaded)
    show_record(broker.records(settings.topic_uploaded)[0])
    print("== GET /documents/{id} before the worker:", client.get(f"/documents/{doc_id}").json()["status"])

    print("== worker")
    run_worker()
    print("== record on", settings.topic_ingested)
    show_record(broker.records(settings.topic_ingested)[0])
    doc = client.get(f"/documents/{doc_id}").json()
    print("== GET /documents/{id} after the worker:", doc["status"], doc["chunks"], "chunks")

    print("== POST /ask")
    r = client.post("/ask", json={"question": "How many days of annual leave do full-time "
                                              "employees get?"})
    print(r.json()["answer"])
    analytics.poll()
    print("== record on", settings.topic_questions)
    show_record(broker.records(settings.topic_questions)[0])

    print("== corrupt PDF")
    r = client.post("/documents", files={"file": ("broken.pdf", CORRUPT)}, headers=headers)
    print(r.status_code, r.json()["status"])
    run_worker()
    print("== record on", settings.topic_dead_letter)
    show_record(broker.records(settings.topic_dead_letter)[0])
    failed = client.get(f"/documents/{r.json()['id']}").json()
    print("== GET /documents/{id}:", failed["status"], "|", failed["error"])

    print("== analytics consumer")
    client.post("/ask", json={"question": "Can employees bring their dogs to the office?"})
    analytics.poll()
    summary = AnalyticsConsumer(broker.consumer(settings.analytics_group_id),
                                settings.topic_questions, settings.topic_ingested
                                ).run(idle_timeout_s=0.1)
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
