# Author: Animesh Kumar Dubey

"""The CLI commands not covered by the end-to-end CLI test: listing documents, plain text
output of search and ask, the configuration errors of the Postgres and Kafka commands, and
the Kafka commands (topics, worker, analytics) wired to the in-memory broker."""

import json
import runpy
import sys

import pytest

from docqa import cli
from docqa.cli import _rank, main
from docqa.events.memory import InMemoryBroker
from docqa.retrieval import Hit, RankScore
from docqa.store import ChunkRow
from tests.conftest import SAMPLE_DIR


@pytest.fixture
def db(tmp_path, monkeypatch):
    for var in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "LLM_PROVIDER", "EMBEDDINGS_PROVIDER",
                "KAFKA_BOOTSTRAP_SERVERS", "DATABASE_URL", "REDIS_URL"):
        monkeypatch.delenv(var, raising=False)
    path = str(tmp_path / "cli.db")
    assert main(["--db", path, "ingest", str(SAMPLE_DIR)]) == 0
    return path


def test_docs_lists_documents_as_text_and_json(db, capsys):
    capsys.readouterr()
    assert main(["--db", db, "docs"]) == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert len(lines) == 5 and any("office-guide.md" in line for line in lines)

    assert main(["--db", db, "docs", "--json"]) == 0
    docs = json.loads(capsys.readouterr().out)
    assert len(docs) == 5 and {"id", "title", "pages"} <= set(docs[0])


def test_search_json_and_pg_mode_without_postgres(db, capsys):
    capsys.readouterr()
    assert main(["--db", db, "search", "annual leave", "--k", "2", "--json"]) == 0
    hits = json.loads(capsys.readouterr().out)
    assert len(hits) == 2 and hits[0]["score"] > 0

    assert main(["--db", db, "search", "annual leave", "--mode", "pg"]) == 2
    assert "needs PostgreSQL" in capsys.readouterr().err


def test_ask_prints_answer_citations_and_refusals(db, capsys):
    capsys.readouterr()
    assert main(["--db", db, "ask", "How much is the home office allowance?"]) == 0
    out = capsys.readouterr().out
    assert "400 EUR" in out and "[1]" in out and "support" in out and "mode hybrid" in out

    assert main(["--db", db, "ask", "What is the airspeed of an unladen swallow?"]) == 0
    assert "refused:" in capsys.readouterr().out


def test_eval_json_summary(db, capsys):
    capsys.readouterr()
    assert main(["--db", db, "eval", "--json"]) == 0
    summary = json.loads(capsys.readouterr().out)
    assert "details" not in summary and summary["queries"] > 0


def test_ingest_reports_errors_and_empty_folders(tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    db = str(tmp_path / "x.db")
    empty = tmp_path / "empty"
    empty.mkdir()
    assert main(["--db", db, "ingest", str(empty)]) == 1
    assert "no .pdf, .md or .txt files found" in capsys.readouterr().err

    broken = tmp_path / "broken.pdf"
    broken.write_bytes(b"%PDF-1.4 not really a pdf")
    assert main(["--db", db, "ingest", str(broken)]) == 1
    assert capsys.readouterr().out.startswith("error")


def test_ingest_reports_a_replaced_document(tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    db = str(tmp_path / "x.db")
    doc = tmp_path / "notes.md"
    doc.write_text("# Notes\n\nThe canteen opens at eight in the morning.\n")
    assert main(["--db", db, "ingest", str(doc)]) == 0
    doc.write_text("# Notes\n\nThe canteen opens at nine in the morning.\n")
    capsys.readouterr()
    assert main(["--db", db, "ingest", str(doc)]) == 0
    assert capsys.readouterr().out.startswith("replaced")


def test_rank_shows_both_rankings_or_a_dash():
    chunk = ChunkRow(1, "d", "slug", "Title", 1, 0, 10, "text")
    hit = Hit(chunk, 0.5, RankScore(1, 2.0), None, RankScore(3, 0.25))
    assert _rank(hit, "hybrid") == "bm25 #1 (2.000)  vector -"
    assert _rank(hit, "pg") == "fts #3 (0.250)  vector -"


def test_postgres_commands_need_database_url(capsys, monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert main(["migrate"]) == 2
    assert "DATABASE_URL is not set" in capsys.readouterr().err
    assert main(["analytics-report"]) == 2
    assert "question events are stored only in Postgres" in capsys.readouterr().err


def test_kafka_commands_need_bootstrap_servers(tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert main(["topics"]) == 2
    assert "KAFKA_BOOTSTRAP_SERVERS is not set" in capsys.readouterr().err
    assert main(["analytics", "--max-messages", "1"]) == 2
    assert main(["--db", str(tmp_path / "w.db"), "worker", "--max-messages", "1"]) == 2


def test_bad_configuration_is_reported_with_its_variable(capsys, monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "CARRIER_PIGEON")
    assert main(["topics"]) == 2
    assert "configuration error" in capsys.readouterr().err


@pytest.fixture
def kafka_env(tmp_path, monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "in-memory:9092")
    monkeypatch.setenv("DOCQA_BLOB_DIR", str(tmp_path / "blobs"))
    broker = InMemoryBroker()
    monkeypatch.setattr("docqa.events.kafka.make_consumer",
                        lambda settings, group, role: broker.consumer(group))
    monkeypatch.setattr("docqa.events.kafka.make_producer",
                        lambda settings, role: broker.producer())
    # the signal handlers are process wide: record them instead of installing them
    installed = []
    monkeypatch.setattr(cli, "_install_stop_handlers", installed.append)
    return broker, installed


def test_topics_creates_or_checks_the_topics(kafka_env, capsys, monkeypatch):
    calls = []

    def ensure(settings, specs, timeout_s):
        calls.append(("ensure", timeout_s))
        return {specs[0].name}

    monkeypatch.setattr("docqa.events.kafka.ensure_topics", ensure)
    assert main(["topics", "--timeout", "3"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith("created") and all(line.startswith("exists") for line in out[1:])
    assert calls == [("ensure", 3.0)]

    monkeypatch.setenv("KAFKA_CREATE_TOPICS", "false")
    monkeypatch.setattr("docqa.events.kafka.missing_topics",
                        lambda settings, specs, timeout_s: {specs[-1].name})
    assert main(["topics"]) == 1
    out = capsys.readouterr().out.splitlines()
    assert out[-1].startswith("missing") and "(not managed here)" in out[0]

    monkeypatch.setattr("docqa.events.kafka.missing_topics",
                        lambda settings, specs, timeout_s: set())
    assert main(["topics"]) == 0


def test_worker_drains_and_prints_its_stats(kafka_env, tmp_path, capsys):
    broker, installed = kafka_env
    assert main(["--db", str(tmp_path / "w.db"), "worker", "--idle-timeout", "0.05",
                 "--stats-interval", "3600"]) == 0
    stats = json.loads(capsys.readouterr().out)
    assert stats["consumed"] == 0 and len(installed) == 1


def test_worker_reports_a_stop(kafka_env, tmp_path, capsys, monkeypatch):
    from docqa.events.worker import IngestWorker, WorkerStopped

    def boom(self, **kwargs):
        raise WorkerStopped("fatal consumer error")

    monkeypatch.setattr(IngestWorker, "run", boom)
    assert main(["--db", str(tmp_path / "w.db"), "worker"]) == 1
    assert "worker stopped: fatal consumer error" in capsys.readouterr().err


def test_analytics_prints_a_summary(kafka_env, capsys):
    broker, installed = kafka_env
    assert main(["analytics", "--idle-timeout", "0.05", "--interval", "3600"]) == 0
    summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert summary["questions"] == 0 and "stored_in_postgres" not in summary
    assert len(installed) == 1


def test_install_stop_handlers_route_signals_to_stop(monkeypatch):
    registered = {}
    monkeypatch.setattr(cli.signal, "signal", lambda sig, fn: registered.setdefault(sig, fn))
    stopped = []
    cli._install_stop_handlers(lambda: stopped.append(True))
    assert set(registered) == {cli.signal.SIGINT, cli.signal.SIGTERM}
    registered[cli.signal.SIGTERM](15, None)
    assert stopped == [True]


def test_module_entry_point_runs_the_cli(monkeypatch, capsys):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setattr(sys, "argv", ["docqa", "migrate"])
    with pytest.raises(SystemExit) as exc:
        runpy.run_module("docqa", run_name="__main__")
    assert exc.value.code == 2

