# Unit tests for the command line interface beyond the offline question path: ingest, upload,
# audit, evaluation run and gate, the HTTP server command, and the Kafka relay and statistics
# consumer wired to in-process fakes of the confluent-kafka clients (no broker, no database).
#
# Author: Animesh Kumar Dubey

import json
import runpy
import signal
import sys

import confluent_kafka
import confluent_kafka.admin
import pytest

from regrag import cli
from regrag.assistant import Assistant
from regrag.events import answer_event
from regrag.store import MemoryStore

from ..conftest import CORPUS, FIXTURES, ROOT, offline_settings


@pytest.fixture
def env(monkeypatch):
    for name in ("DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS", "OPENAI_API_KEY", "ANTHROPIC_API_KEY",
                 "VOYAGE_API_KEY", "LLM_PROVIDER", "EMBEDDINGS_PROVIDER", "SEARCH_BACKEND", "REGRAG_API_KEY",
                 "KAFKA_CREATE_TOPICS", "WORKER_HEARTBEAT_FILE"):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


@pytest.fixture
def shared_store(env):
    """Every command in the test opens the same in-memory store, as replicas would share Postgres."""
    store = MemoryStore(keep_outbox=True)
    store.close = lambda: None  # the CLI closes what it opened; keep it readable between commands
    env.setattr("regrag.assistant.open_store", lambda settings, keep_outbox=False: store)
    env.setattr("regrag.store.open_store", lambda settings, keep_outbox=False: store)
    return store


# ---- fakes of the confluent-kafka clients ----------------------------------------------


class FakeProducer:
    instances: list["FakeProducer"] = []

    def __init__(self, conf=None, fail=None):
        self.conf, self.records, self.fail = conf, [], fail
        FakeProducer.instances.append(self)

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        self.records.append((topic, key, value, dict(headers or [])))
        if on_delivery:
            on_delivery(self.fail, None)

    def poll(self, _t):
        return 0

    def flush(self, _t=None):
        return 0


class FakeMsg:
    def __init__(self, value, offset, error=None):
        self._value, self._offset, self._error = value, offset, error

    def value(self):
        return self._value

    def key(self):
        return b"k"

    def headers(self):
        return []

    def topic(self):
        return "regrag-py.answers.v1"

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def error(self):
        return self._error


class FakeConsumer:
    queue: list = []

    def __init__(self, conf=None):
        self.conf, self.commits, self.closed = conf, [], False

    def subscribe(self, topics):
        self.topics = topics

    def poll(self, _t):
        return FakeConsumer.queue.pop(0) if FakeConsumer.queue else None

    def commit(self, message=None, asynchronous=True):
        self.commits.append(message.offset())

    def close(self):
        self.closed = True


class FakeFuture:
    def __init__(self, exc=None):
        self.exc = exc

    def result(self):
        if self.exc:
            raise self.exc


class FakeAdmin:
    existing: set = set()
    created: list = []

    def __init__(self, conf=None):
        self.conf = conf

    def list_topics(self, timeout=None):
        return type("Meta", (), {"topics": {t: None for t in FakeAdmin.existing}})()

    def create_topics(self, topics):
        FakeAdmin.created.extend(t.topic for t in topics)
        return {t.topic: FakeFuture() for t in topics}


@pytest.fixture
def fake_kafka(env):
    FakeProducer.instances.clear()
    FakeConsumer.queue = []
    FakeAdmin.existing, FakeAdmin.created = set(), []
    env.setattr(confluent_kafka, "Producer", FakeProducer)
    env.setattr(confluent_kafka, "Consumer", FakeConsumer)
    env.setattr(confluent_kafka.admin, "AdminClient", FakeAdmin)
    env.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
    return env


# ---- corpus, upload, audit -----------------------------------------------------------------


def test_ingest_indexes_the_folder(env, capsys):
    assert cli.main(["ingest"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out == out | {"documents": 9, "changed": 9, "store": "memory", "stored_documents": 9}
    assert cli.main(["ingest", str(CORPUS)]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["documents"] == 9 and out["chunks"] > 9 and out["embedder"] == "hashing-stand-in-384"
    assert cli.main(["ingest", str(ROOT / "schemas")]) == 1
    assert "no Markdown documents" in capsys.readouterr().err


def test_ingest_brings_new_files_into_a_store_that_already_holds_documents(shared_store, env, capsys, tmp_path):
    Assistant(offline_settings(), store=shared_store).ingest_folder()
    text = (CORPUS / "kyc-cdd-policy.md").read_text(encoding="utf-8").replace("version: 3.1", "version: 3.2")
    (tmp_path / "kyc-cdd-policy-v3.2.md").write_text(text, encoding="utf-8")
    env.setenv("CORPUS_DIR", str(tmp_path))
    assert cli.main(["ingest"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out == out | {"documents": 1, "changed": 1, "stored_documents": 10}


def test_upload_adds_a_version(env, capsys, tmp_path):
    text = (CORPUS / "kyc-cdd-policy.md").read_text(encoding="utf-8").replace("version: 3.1", "version: 3.2")
    path = tmp_path / "kyc-cdd-policy-v3.2.md"
    path.write_text(text, encoding="utf-8")
    assert cli.main(["upload", str(path)]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out == out | {"created": True, "doc_id": "kyc-cdd-policy", "version": "3.2"}
    bad = tmp_path / "bad.md"
    bad.write_text("no front matter here", encoding="utf-8")
    assert cli.main(["upload", str(bad)]) == 1
    assert "cannot parse the document" in capsys.readouterr().err


def test_audit_finds_the_request(shared_store, capsys):
    assert cli.main(["ask", "How often are high risk customers reviewed?", "--json"]) == 0
    rid = json.loads(capsys.readouterr().out)["request_id"]
    assert cli.main(["audit", rid]) == 0
    record = json.loads(capsys.readouterr().out)
    assert record["request_id"] == rid and record["refused"] is False and record["citations"]
    assert cli.main(["audit", "0" * 32]) == 1
    assert "no audit record" in capsys.readouterr().err


def test_search_json_and_dense_text(env, capsys):
    assert cli.main(["search", "chargeback time limit", "--k", "3", "--json"]) == 0
    res = json.loads(capsys.readouterr().out)
    assert res["mode"] == "hybrid" and len(res["results"]) == 3
    assert cli.main(["search", "chargeback time limit", "--k", "2", "--mode", "dense"]) == 0
    out = capsys.readouterr().out
    # dense ranking has no BM25 side, and the footer names the mode and backend
    assert "bm25 -" in out and "dense #1" in out and "(dense, as of" in out and "memory backend" in out


def test_ask_prints_the_refusal(env, capsys):
    assert cli.main(["ask", "What is a good recipe for banana bread?"]) == 0
    out = capsys.readouterr().out
    assert "refused: OUT_OF_SCOPE" in out and "generator extractive" in out


def test_configuration_error_exits_2(env, capsys):
    env.setenv("ASK_MODE", "fuzzy")
    assert cli.main(["documents"]) == 2
    assert "configuration error: ASK_MODE" in capsys.readouterr().err


# ---- evaluation ----------------------------------------------------------------------------


def test_eval_run_writes_full_and_summary_reports(env, capsys, tmp_path):
    full = tmp_path / "out" / "report.json"
    assert cli.main(["eval", "run", "--out", str(full)]) == 0
    out = capsys.readouterr().out
    assert f"report written to {full}" in out
    report = json.loads(full.read_text())
    assert report["config"]["name"] == "good" and len(report["items"]) == report["config"]["items"] == 79
    assert "latency_ms" in report
    summary = tmp_path / "summary.json"
    assert cli.main(["eval", "run", "--config", "degraded", "--summary-only", "--out", str(summary)]) == 0
    capsys.readouterr()
    data = json.loads(summary.read_text())
    assert data["config"]["name"] == "degraded" and "items" not in data and "latency_ms" not in data


def test_eval_gate_runs_the_configuration_when_no_report_is_given(env, capsys, tmp_path):
    baseline = ROOT / "baselines" / "baseline.json"
    assert cli.main(["eval", "gate", "--baseline", str(baseline), "--out", str(tmp_path / "g.json")]) == 0
    assert "PASSED" in capsys.readouterr().out
    assert json.loads((tmp_path / "g.json").read_text())["passed"] is True
    assert cli.main(["eval", "gate", "--baseline", str(baseline), "--config", "degraded"]) == 1
    assert "FAILED" in capsys.readouterr().out
    assert (FIXTURES / "eval_report_good.json").exists()


# ---- server, stats -------------------------------------------------------------------------


def test_serve_starts_uvicorn_with_the_factory(env):
    calls = []
    env.setattr("uvicorn.run", lambda app, **kw: calls.append((app, kw)))
    assert cli.main(["serve", "--host", "0.0.0.0", "--port", "9001"]) == 0
    assert calls == [("regrag.api:get_app", {"factory": True, "host": "0.0.0.0", "port": 9001,
                                              "log_config": None})]


def test_stats_on_an_empty_memory_store(env, capsys):
    assert cli.main(["stats"]) == 0
    assert json.loads(capsys.readouterr().out) == {"document_stats": [], "refusal_stats": {}, "outbox_pending": 0}


# ---- Kafka commands -------------------------------------------------------------------------


def test_topics_creates_the_missing_ones(fake_kafka, capsys):
    FakeAdmin.existing = {"regrag-py.answers.v1"}
    assert cli.main(["topics"]) == 0
    out = capsys.readouterr().out
    assert FakeAdmin.created == ["regrag-py.answers.v1.dlt", "regrag-py.corpus.v1"]
    assert "created now: regrag-py.answers.v1.dlt, regrag-py.corpus.v1" in out
    FakeAdmin.existing = set(FakeAdmin.created) | FakeAdmin.existing
    assert cli.main(["topics"]) == 0
    assert "created now: none" in capsys.readouterr().out


def test_relay_needs_a_database_and_publishes_the_outbox_once(fake_kafka, shared_store, capsys):
    assert cli.main(["relay", "--once"]) == 2
    assert "outbox relay needs DATABASE_URL" in capsys.readouterr().err
    fake_kafka.setenv("DATABASE_URL", "postgresql://u:p@db.invalid/x")
    shared_store.record_answer({"request_id": R1}, answer_event("regrag-py.answers.v1", _audit(R1)))
    assert cli.main(["relay", "--once"]) == 0
    assert capsys.readouterr().out.strip() == "published 1 events"
    (producer,) = FakeProducer.instances
    assert producer.conf["enable.idempotence"] is True
    assert [(r[0], r[1]) for r in producer.records] == [("regrag-py.answers.v1", R1.encode())]
    assert shared_store.outbox_pending() == 0 and FakeAdmin.created  # topics were created first


def test_every_command_closes_the_store_it_opened(fake_kafka, shared_store, capsys):
    """An open connection pool keeps its threads, and the process, alive for another 20 seconds."""
    closed = []
    shared_store.close = lambda: closed.append(1)
    assert cli.main(["stats"]) == 0 and len(closed) == 1
    fake_kafka.setenv("DATABASE_URL", "postgresql://unused/db")

    def fail(_limit):
        raise ValueError("a bug")

    shared_store.fetch_outbox = fail
    assert cli.main(["relay", "--once"]) == 1 and len(closed) == 2


def test_relay_loop_runs_until_stopped(fake_kafka, shared_store, tmp_path):
    fake_kafka.setenv("DATABASE_URL", "postgresql://u:p@db.invalid/x")
    fake_kafka.setenv("KAFKA_CREATE_TOPICS", "false")
    fake_kafka.setenv("OUTBOX_POLL_INTERVAL_S", "0")
    fake_kafka.setenv("WORKER_HEARTBEAT_FILE", str(tmp_path / "beat"))
    for rid in (R1, "2" * 32):
        shared_store.record_answer({"request_id": rid}, answer_event("regrag-py.answers.v1", _audit(rid)))
    checks = iter([False, False, True])
    fake_kafka.setattr(cli, "_stopper", lambda: lambda: next(checks))
    assert cli.main(["relay"]) == 0
    assert shared_store.outbox_pending() == 0 and (tmp_path / "beat").exists()
    assert FakeAdmin.created == []  # KAFKA_CREATE_TOPICS=false


def test_consume_stats_applies_and_dead_letters(fake_kafka, shared_store, capsys):
    good = json.dumps(answer_event("regrag-py.answers.v1", _audit(R1))[2]).encode()
    FakeConsumer.queue = [FakeMsg(good, 0), FakeMsg(b"", 1, error="partition EOF"), FakeMsg(b"{not json", 2),
                          FakeMsg(good, 3)]
    assert cli.main(["consume-stats", "--max-records", "3"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["consumer"] == {"consumed": 3, "applied": 1, "duplicates": 1, "dead_lettered": 1, "retries": 0}
    assert out["document_stats"][0]["doc_id"] == "kyc-cdd-policy"
    dlt = [r for p in FakeProducer.instances for r in p.records]
    assert [(r[0], r[2]) for r in dlt] == [("regrag-py.answers.v1.dlt", b"{not json")]
    assert dlt[0][3]["dlt.source"] == b"regrag-py.answers.v1/0/2"


def test_consume_stats_stops_when_idle(fake_kafka, shared_store, capsys):
    fake_kafka.setenv("KAFKA_CREATE_TOPICS", "0")
    assert cli.main(["consume-stats", "--idle-timeout", "0"]) == 0
    assert json.loads(capsys.readouterr().out)["consumer"]["consumed"] == 0


def test_stopper_flips_on_sigterm():
    before = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
    try:
        stop = cli._stopper()
        assert stop() is False
        signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)
        assert stop() is True
    finally:
        signal.signal(signal.SIGTERM, before[0])
        signal.signal(signal.SIGINT, before[1])


def test_module_entry_point(env, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["regrag", "documents", "--as-of", "2025-06-01"])
    with pytest.raises(SystemExit) as exc:
        runpy.run_module("regrag", run_name="__main__")
    assert exc.value.code == 0
    assert "kyc-cdd-policy" in capsys.readouterr().out


R1 = "1" * 32


def _audit(rid):
    return {"request_id": rid, "created_at": "2026-12-17T10:00:00+00:00", "question_sha256": "b" * 64,
            "as_of": "2026-12-17", "mode": "hybrid", "refused": False, "refusal_reason": None,
            "latency_ms": 2.5, "generator": "g", "corpus_version": "v",
            "citations": [{"doc_id": "kyc-cdd-policy", "chunk_id": "kyc-cdd-policy:3.1:3.2:1"}],
            "retrieved": [{"chunk_id": "kyc-cdd-policy:3.1:3.2:1"}]}
