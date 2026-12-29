# Tests for the paths the other offline tests leave out: the CLI's text output, export to
# stdout and the module entry point; the worker entry point wired to the in-memory Kafka
# broker; Kafka client and topic helpers against fakes of confluent-kafka; the model-backed
# map step of global search; adapter and factory errors; and the corpus generator's command.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import runpy
import signal
import sys
from dataclasses import replace

import confluent_kafka
import confluent_kafka.admin
import httpx
import psycopg
import pytest
import respx

from graphrag_kb.cli import main
from graphrag_kb.events import kafka as kafka_mod
from graphrag_kb.events.memory import FakeConsumer, FakeProducer, InMemoryBroker
from graphrag_kb.events.publisher import DocumentPublisher
from graphrag_kb.events.worker import run_worker, wait_for_schema
from graphrag_kb.llm import UsageMeter, build_chat_model, build_embedder
from graphrag_kb.llm.anthropic import AnthropicChat
from graphrag_kb.llm.base import LLMError, LLMResponse
from graphrag_kb.llm.openai import OpenAIChat, OpenAIEmbedder
from graphrag_kb.migrate import discover
from graphrag_kb.query.global_search import choose_level, map_llm
from graphrag_kb.runtime import build_runtime
from graphrag_kb.store.memory import MemoryStore
from scripts import generate_corpus

from .conftest import CORPUS, corpus_docs, offline_settings

OPENAI = "https://api.openai.test/v1"
ANTHROPIC = "https://api.anthropic.test"


@pytest.fixture(scope="module")
def snapshot(tmp_path_factory):
    path = str(tmp_path_factory.mktemp("kg") / "graph.json")
    assert main(["--snapshot", path, "index", "--corpus", str(CORPUS)]) == 0
    return path


# ---- CLI text output ------------------------------------------------------------------------


def test_index_prints_a_text_summary(tmp_path, capsys):
    assert main(["--snapshot", str(tmp_path / "g.json"), "index", "--corpus", str(CORPUS), "--full"]) == 0
    first, second = capsys.readouterr().out.splitlines()
    assert first.startswith("full index: 46 of 46 documents extracted, 169 chunks (0 skipped)")
    assert "extractor pattern-stand-in" in first and "cost 0.0000 USD" in first
    assert second.startswith("graph: 65 entities, 119 relations, 127 claims, 27 communities") and "(memory)" in second


def test_local_query_prints_citations_and_the_entity_path(snapshot, capsys):
    assert main(["--snapshot", snapshot, "query", "Who leads the Payments team?"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("Dana Whitlock leads the Payments team. [1]")
    assert "[1] Payments team / People (team-payments#1)" in out
    assert "path: Payments -> Dana Whitlock" in out
    assert "mode local (heuristic: names payments), support 1.000" in out and "generator extractive-stand-in" in out


def test_global_query_prints_the_communities(snapshot, capsys):
    assert main(["--snapshot", snapshot, "query", "What are the main risks across all vendor contracts?"]) == 0
    out = capsys.readouterr().out
    assert "communities: L0-C" in out and "mode global (heuristic: thematic cue 'across')" in out
    assert "vendor-northgate-cloud#3" in out


def test_a_refusal_prints_its_reason(snapshot, capsys):
    assert main(["--snapshot", snapshot, "query", "What are the main themes?", "--mode", "global"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("Not found in the documents.")
    assert "refused: no context was retrieved" in out


def test_export_json_to_stdout(snapshot, capsys):
    assert main(["--snapshot", snapshot, "export-graph", "--format", "json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert len(data["nodes"]) == 65 and data["links"]


def test_stats_counts_communities_per_level(snapshot, capsys):
    assert main(["--snapshot", snapshot, "stats"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["backend"] == "memory" and sum(out["communities_by_level"].values()) == out["communities"] == 27
    assert out["last_runs"][0]["status"] == "succeeded"


def test_module_entry_point(snapshot, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["graphrag_kb", "--snapshot", snapshot, "stats"])
    with pytest.raises(SystemExit) as exc:
        runpy.run_module("graphrag_kb", run_name="__main__")
    assert exc.value.code == 0 and json.loads(capsys.readouterr().out)["documents"] == 46


# ---- worker entry point --------------------------------------------------------------------------


@pytest.fixture
def wired(monkeypatch):
    """run_worker with the in-memory broker and an in-memory runtime in place of Kafka and Postgres."""
    broker = InMemoryBroker()
    store = MemoryStore()
    created = []
    closed = []
    monkeypatch.setattr(kafka_mod, "make_producer", lambda settings, role: FakeProducer(broker))
    monkeypatch.setattr(kafka_mod, "make_consumer", lambda settings, group, role: FakeConsumer(broker, group))
    monkeypatch.setattr(kafka_mod, "ensure_topics", lambda settings, replication=1: created.append(replication))

    def runtime(settings):
        rt = build_runtime(replace(settings, database_url=""), store=store)
        rt.close = lambda: closed.append(True)
        return rt

    monkeypatch.setattr("graphrag_kb.runtime.build_runtime", runtime)
    monkeypatch.setattr("graphrag_kb.migrate.pending_migrations", lambda conninfo, schema: [])
    handlers = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
    settings = offline_settings(kafka_bootstrap_servers="broker:9092", database_url="postgresql://db/kg")
    yield broker, store, settings, created, closed
    signal.signal(signal.SIGTERM, handlers[0])
    signal.signal(signal.SIGINT, handlers[1])


def test_extract_then_community_worker_from_the_entry_point(wired):
    broker, store, settings, created, closed = wired
    publisher = DocumentPublisher(FakeProducer(broker), settings)
    for doc in corpus_docs()[:3]:
        store.upsert_document(doc)
        publisher.publish_ingested(doc)
    assert run_worker(settings, "extract", idle_timeout_s=0) == 0
    assert created == [1] and closed == [True]
    assert store.stats()["documents"] == 3 and len(broker.messages("kg.graph.updated")) == 3
    assert run_worker(replace(settings, kafka_create_topics=False), "communities", max_messages=3) == 0
    assert created == [1] and store.community_revision() >= store.graph_revision()


def test_worker_signal_handler_stops_the_loop(wired, monkeypatch):
    _, _, settings, _, closed = wired

    def loop(worker, *, max_messages, idle_timeout_s, should_stop):
        assert should_stop() is False
        signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)
        assert should_stop() is True
        return 0

    monkeypatch.setattr("graphrag_kb.events.worker.run_loop", loop)
    assert run_worker(settings, "extract") == 0 and closed == [True]


def test_worker_waits_for_the_database_and_its_migrations(wired, monkeypatch):
    _, _, settings, created, _ = wired
    answers = [psycopg.OperationalError("connection refused"), discover()[1:], []]
    slept = []

    def pending(conninfo, schema):
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr("graphrag_kb.migrate.pending_migrations", pending)
    monkeypatch.setattr("graphrag_kb.events.worker.time.sleep", slept.append)
    assert run_worker(settings, "extract", idle_timeout_s=0) == 0
    assert answers == [] and slept == [2.0, 2.0] and created == [1]
    assert wait_for_schema(settings, lambda: True, slept.append) is False


def test_worker_needs_a_database_and_a_known_role(wired):
    _, _, settings, _, _ = wired
    assert run_worker(replace(settings, database_url=""), "extract") == 2
    assert run_worker(settings, "summarise") == 2


# ---- Kafka helpers against fakes of confluent-kafka ------------------------------------------------


class _Future:
    def __init__(self, exc=None):
        self.exc = exc

    def result(self, timeout=None):
        if self.exc:
            raise self.exc


def test_real_client_factories_and_topic_creation(monkeypatch):
    settings = offline_settings(kafka_bootstrap_servers="broker:9092")
    made = {}
    monkeypatch.setattr(confluent_kafka, "Producer", lambda conf: made.setdefault("producer", conf))
    monkeypatch.setattr(confluent_kafka, "Consumer", lambda conf: made.setdefault("consumer", conf))
    kafka_mod.make_producer(settings, "api")
    kafka_mod.make_consumer(settings, "kg-extract", "extract")
    assert made["producer"]["acks"] == "all" and made["producer"]["client.id"] == "graphrag-api"
    assert made["consumer"]["group.id"] == "kg-extract" and made["consumer"]["enable.auto.commit"] is False

    exists = confluent_kafka.KafkaException(confluent_kafka.KafkaError(confluent_kafka.KafkaError.TOPIC_ALREADY_EXISTS))
    outcomes = {settings.topic_ingested_dlt: exists}

    class Admin:
        def __init__(self, conf):
            self.conf = conf

        def create_topics(self, topics, operation_timeout=None, request_timeout=None):
            return {t.topic: _Future(outcomes.get(t.topic)) for t in topics}

    monkeypatch.setattr(confluent_kafka.admin, "AdminClient", Admin)
    created = kafka_mod.ensure_topics(settings)
    assert settings.topic_ingested_dlt not in created and settings.topic_ingested in created and len(created) == 3
    outcomes[settings.topic_graph_updated] = confluent_kafka.KafkaException(
        confluent_kafka.KafkaError(confluent_kafka.KafkaError.CLUSTER_AUTHORIZATION_FAILED)
    )
    with pytest.raises(confluent_kafka.KafkaException):
        kafka_mod.ensure_topics(settings)


# ---- global search map step with a model ------------------------------------------------------------


class ScriptedModel:
    name = "scripted"

    def __init__(self, replies):
        self.replies, self.prompts = list(replies), []

    def complete(self, prompt, *, prompt_version, max_tokens=1024, json_mode=False):
        self.prompts.append((prompt, prompt_version, json_mode))
        return LLMResponse(self.replies.pop(0), "scripted", 10, 5)


def test_map_llm_keeps_cited_points_and_drops_bad_output(indexed):
    reports = indexed.store.reports()[:3]
    allowed = reports[0].findings[0].chunk_ids[0]
    model = ScriptedModel(
        [
            json.dumps(
                {
                    "points": [
                        {"description": "Renewal risk", "score": 80, "chunk_ids": [allowed, "not-in-this-report#9"]},
                        {"description": "Weak point", "score": 1, "chunk_ids": [allowed]},
                        {"description": "Uncited", "score": 90, "chunk_ids": ["elsewhere#1"]},
                    ]
                }
            ),
            "this is not JSON",
            json.dumps({"points": [], "extra": True}),
        ]
    )
    points = map_llm("What are the main risks?", reports, model)
    assert [(p.community_id, p.description, p.score, p.chunk_ids) for p in points] == [
        (reports[0].community_id, "Renewal risk", 80, [allowed])
    ]
    assert len(model.prompts) == 3 and all(json_mode for _, _, json_mode in model.prompts)
    assert "Title: " in model.prompts[0][0] and "What are the main risks?" in model.prompts[0][0]
    assert choose_level([], 0) is None
    assert choose_level(reports, 7) == min(r.level for r in reports)


# ---- adapters and factory ----------------------------------------------------------------------------


@respx.mock
def test_http_errors_not_json_and_bad_retry_after():
    sleeps = []
    respx.post(f"{OPENAI}/chat/completions").mock(
        side_effect=[
            httpx.Response(429, headers={"retry-after": "soon"}),
            httpx.Response(200, content=b"<html>"),
        ]
    )
    with pytest.raises(LLMError, match="not JSON"):
        OpenAIChat("k", base_url=OPENAI, sleep=sleeps.append).complete("hi", prompt_version="v")
    assert sleeps == [0.5]  # an unreadable Retry-After falls back to the backoff


@respx.mock
def test_openai_embedder_rejects_bad_shapes():
    route = respx.post(f"{OPENAI}/embeddings")
    route.mock(return_value=httpx.Response(200, json={"rows": []}))
    with pytest.raises(LLMError, match="unexpected OpenAI embeddings response shape"):
        OpenAIEmbedder("k", dim=4, base_url=OPENAI).embed(["a"])
    route.mock(return_value=httpx.Response(200, json={"data": [{"index": 0, "embedding": [0.1, 0.2]}]}))
    with pytest.raises(LLMError, match="wrong number or size"):
        OpenAIEmbedder("k", dim=4, base_url=OPENAI).embed(["a"])


@respx.mock
def test_anthropic_rejects_a_bad_shape():
    respx.post(f"{ANTHROPIC}/v1/messages").mock(return_value=httpx.Response(200, json={"content": "text"}))
    with pytest.raises(LLMError, match="unexpected Anthropic response shape"):
        AnthropicChat("k", base_url=ANTHROPIC).complete("hi", prompt_version="v")


def test_factory_builds_each_provider_and_names_the_missing_key():
    meter = UsageMeter()
    chat = build_chat_model(offline_settings(llm_provider="openai", openai_api_key="k"), meter)
    assert chat is not None and chat.name.startswith("openai:")
    with pytest.raises(ValueError, match="ANTHROPIC_API_KEY"):
        build_chat_model(offline_settings(llm_provider="anthropic"), meter)
    emb = build_embedder(offline_settings(embeddings_provider="openai", openai_api_key="k"))
    assert isinstance(emb, OpenAIEmbedder) and emb.dim == offline_settings().embedding_dim
    with pytest.raises(ValueError, match="EMBEDDINGS_PROVIDER=openai needs OPENAI_API_KEY"):
        build_embedder(offline_settings(embeddings_provider="openai"))


# ---- corpus generator command --------------------------------------------------------------------


def test_generator_check_passes_on_the_committed_files(capsys):
    assert generate_corpus.main(["--check"]) == 0
    assert capsys.readouterr().out.strip() == "ok: 46 documents and the question set match the generator"


def test_generator_writes_into_a_folder_and_check_reports_problems(monkeypatch, tmp_path, capsys):
    corpus, questions = tmp_path / "data" / "corpus", tmp_path / "data" / "eval" / "questions.jsonl"
    monkeypatch.setattr(generate_corpus, "ROOT", tmp_path)
    monkeypatch.setattr(generate_corpus, "CORPUS_DIR", corpus)
    monkeypatch.setattr(generate_corpus, "QUESTIONS_FILE", questions)
    assert generate_corpus.main(["--check"]) == 1
    err = capsys.readouterr().err
    assert "missing: data/corpus/" in err and "run: python -m scripts.generate_corpus" in err
    corpus.mkdir(parents=True)
    (corpus / "old-team.md").write_text("stale", encoding="utf-8")
    assert generate_corpus.main([]) == 0
    assert capsys.readouterr().out.strip().startswith("wrote 46 documents to data/corpus and ")
    assert not (corpus / "old-team.md").exists() and len(list(corpus.glob("*.md"))) == 46
    assert questions.read_text() == (CORPUS.parent / "eval" / "questions.jsonl").read_text()
    (corpus / "team-payments.md").write_text("edited", encoding="utf-8")
    (corpus / "extra.md").write_text("extra", encoding="utf-8")
    assert generate_corpus.main(["--check"]) == 1
    err = capsys.readouterr().err
    assert "differs: data/corpus/team-payments.md" in err and "unexpected: data/corpus/extra.md" in err


def test_generator_entry_point(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["generate_corpus", "--check"])
    with pytest.raises(SystemExit) as exc:
        runpy.run_module("scripts.generate_corpus", run_name="__main__")
    assert exc.value.code == 0 and capsys.readouterr().out.startswith("ok: 46 documents")
