# Tests for the API's error paths: a query the engine rejects, an evaluation report that
# cannot be read, an unexpected exception (the catch-all handler), the Kafka publisher built
# from the settings and the uvicorn factory.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import logging

from fastapi import FastAPI
from fastapi.testclient import TestClient

from graphrag_kb import api
from graphrag_kb.events import publisher as publisher_mod

from .conftest import API_KEY


def test_a_question_the_engine_rejects_is_422(fresh_runtime):
    rt = fresh_runtime(api_keys=(API_KEY,))

    def reject(question, mode):
        raise ValueError(f"cannot answer in mode {mode}")

    rt.engine.query = reject
    r = TestClient(api.create_app(rt)).post("/query", json={"question": "Who leads Payments?", "mode": "local"})
    assert r.status_code == 422 and r.json() == {"detail": "cannot answer in mode local"}


def test_an_unreadable_evaluation_report_is_500(make_client, tmp_path):
    report = tmp_path / "eval_report.json"
    report.write_text("{not json", encoding="utf-8")
    r = make_client(index=False, eval_report_path=report).get("/evaluation")
    assert r.status_code == 500 and r.json() == {"detail": "the evaluation report could not be read"}


def test_an_unexpected_error_is_a_logged_500_without_details(fresh_runtime, caplog):
    rt = fresh_runtime(api_keys=(API_KEY,))

    def boom(question, mode):
        raise RuntimeError("secret connection string in the message")

    rt.engine.query = boom
    client = TestClient(api.create_app(rt), raise_server_exceptions=False)
    with caplog.at_level(logging.ERROR, logger="graphrag_kb.api"):
        r = client.post("/query", json={"question": "Who leads the Payments team?"})
    assert r.status_code == 500 and r.json() == {"detail": "internal error"}
    assert "secret" not in r.text
    assert any("unhandled error on /query" in rec.getMessage() for rec in caplog.records)


def test_the_kafka_publisher_is_built_from_the_settings(fresh_runtime, monkeypatch):
    built = []

    class Recorder:
        def publish_ingested(self, doc, correlation_id=None):
            built[0].append(doc.doc_id)
            return {"topic": "kg.document.ingested", "partition": 0, "offset": 0}

    def from_settings(settings):
        built.append([])
        assert settings.kafka_bootstrap_servers == "broker:9092"
        return Recorder()

    monkeypatch.setattr(publisher_mod.DocumentPublisher, "from_settings", staticmethod(from_settings))
    rt = fresh_runtime(api_keys=(API_KEY,), kafka_bootstrap_servers="broker:9092")
    client = TestClient(api.create_app(rt))
    doc = "---\nid: team-x\ntitle: X team\ntype: team\nentity: X\n---\n\n# X team\n\nThe X team is led by Ana Diaz.\n"
    r = client.post("/documents", json={"content": doc}, headers={"X-API-Key": API_KEY})
    assert r.status_code == 202 and r.json()["status"] == "queued"
    assert built == [["team-x"]]


def test_the_uvicorn_factory_builds_the_app_from_the_environment(monkeypatch, tmp_path):
    monkeypatch.setenv("KG_SNAPSHOT", str(tmp_path / "missing.json"))
    app = api.get_app()
    assert isinstance(app, FastAPI)
    assert TestClient(app).get("/healthz").json() == {"status": "ok"}
