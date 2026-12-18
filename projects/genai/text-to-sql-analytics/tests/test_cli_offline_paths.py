# Tests for the offline paths the other tests leave out: the whole evaluation set through
# the stand-in planner (each answer compared with the gold SQL's result), every CLI command
# that runs without services (index-schema, ask, eval, review, worker on the in-memory
# broker, serve and the module entry point), model-call retries and malformed replies, and
# the best-effort shutdown and function-name fallbacks.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import runpy
import sys

import httpx
import pytest
import respx
from sqlglot import exp

from sqlagent.cli import main
from sqlagent.evaluation import EVAL_DIR, Evaluator, Gates, load_set
from sqlagent.events import kafka as kafka_mod
from sqlagent.events.memory import FakeConsumer, FakeProducer, InMemoryBroker
from sqlagent.guard import function_name
from sqlagent.llm.anthropic import AnthropicChat
from sqlagent.llm.base import LLMError
from sqlagent.llm.http import post_json
from sqlagent.llm.openai import OpenAIEmbedder

# ---- the whole evaluation set ------------------------------------------------------------------


def test_every_evaluation_question_matches_its_gold_result(runtime):
    report = Evaluator(runtime, EVAL_DIR).run(Gates())
    questions = load_set(EVAL_DIR / "questions.yaml")
    assert report.summary["questions"] == len(questions) == 80
    # every answerable question returns the gold result set and every unanswerable one is refused
    wrong = [(r.qid, r.status, r.question) for r in report.results if not r.correct]
    assert wrong == []
    assert report.summary["execution_accuracy"] == 1.0 and report.summary["refusal_accuracy"] == 1.0
    assert report.summary["false_refusals"] == 0 and report.summary["valid_sql_rate"] == 1.0
    assert len(report.holdout_results) == 30
    assert report.passed and all(g["passed"] for g in report.gates.values())


# ---- CLI commands ------------------------------------------------------------------------------


@pytest.fixture
def cli_env(warehouse_path, monkeypatch, tmp_path):
    monkeypatch.setenv("WAREHOUSE_PATH", str(warehouse_path))
    monkeypatch.setenv("EVAL_REPORT_PATH", str(tmp_path / "eval_report.json"))
    return tmp_path


def test_index_schema_prints_the_document_counts(cli_env, capsys):
    assert main(["index-schema"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("indexed ") and "schema documents (memory" in out
    assert "table " in out and "example " in out


def test_ask_prints_rows_assumptions_definitions_and_the_chart(cli_env, capsys):
    assert main(["ask", "--rows", "3", "Monthly", "net", "revenue", "in", "2024"]) == 0
    out = capsys.readouterr().out
    assert "status: answered" in out and "\nSQL:\nSELECT" in out
    assert "... 9 more rows" in out
    assert "  definition: Net revenue:" in out
    assert "  chart: line" in out and "ms, data version" in out


def test_ask_prints_a_refusal_with_its_reason(cli_env, capsys):
    assert main(["ask", "Drop", "the", "customers", "table"]) == 0
    out = capsys.readouterr().out
    assert "status: refused" in out and "SQL:" not in out


def test_eval_writes_the_report_and_lists_the_gates(cli_env, capsys):
    out_file = cli_env / "report.json"
    rc = main(["eval", "--gate", "--no-holdout", "--show-failures", "--output", str(out_file)])
    out = capsys.readouterr().out
    assert rc == 0
    assert "gate ok   execution_accuracy: 1.0 (min 0.85)" in out
    assert "FAIL " not in out and f"report written to {out_file}" in out
    report = json.loads(out_file.read_text())
    assert report["summary"]["questions"] == 80 and report["holdout_results"] == []


def test_eval_gate_fails_when_a_threshold_is_out_of_reach(cli_env, capsys):
    assert main(["eval", "--gate", "--no-holdout", "--min-ex", "1.01"]) == 1
    assert "gate FAIL execution_accuracy: 1.0 (min 1.01)" in capsys.readouterr().out
    # without --gate the run reports the failure but exits 0
    assert main(["eval", "--no-holdout", "--min-ex", "1.01"]) == 0
    assert (cli_env / "eval_report.json").is_file()


def test_review_lists_candidates_and_needs_an_id(cli_env, capsys):
    assert main(["review", "list", "--status", "all"]) == 0
    assert capsys.readouterr().out.strip().endswith("0 candidate(s)")
    assert main(["review", "approve"]) == 2
    assert "approve and reject need --id" in capsys.readouterr().err


def test_kafka_commands_need_a_broker(capsys):
    assert main(["topics"]) == 2
    assert "KAFKA_BOOTSTRAP_SERVERS is not set" in capsys.readouterr().err
    assert main(["worker", "--role", "audit"]) == 2
    assert "the workers need KAFKA_BOOTSTRAP_SERVERS" in capsys.readouterr().err


@pytest.fixture
def fake_kafka(monkeypatch):
    broker = InMemoryBroker()
    created: list[str] = []
    consumers: list[FakeConsumer] = []

    def make_consumer(settings, group_id, role):
        consumer = FakeConsumer(broker, group_id)
        consumers.append(consumer)
        return consumer

    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker.test:9092")
    monkeypatch.setattr(kafka_mod, "make_producer", lambda settings, role: FakeProducer(broker))
    monkeypatch.setattr(kafka_mod, "make_consumer", make_consumer)
    monkeypatch.setattr(kafka_mod, "ensure_topics", lambda settings, replication=1: created.append("x") or ["a", "b"])
    return broker, created, consumers


@pytest.mark.parametrize("role", ["audit", "feedback"])
def test_worker_runs_until_idle_and_closes_its_consumer(fake_kafka, role, capsys):
    _, created, consumers = fake_kafka
    assert main(["worker", "--role", role, "--max-idle", "0"]) == 0
    stats = json.loads(capsys.readouterr().out)
    assert stats["processed"] == 0 and stats["dead_lettered"] == 0
    assert created == ["x"] and len(consumers) == 1 and consumers[0].closed


def test_worker_skips_topic_creation_when_disabled(fake_kafka, monkeypatch, capsys):
    _, created, _ = fake_kafka
    monkeypatch.setenv("KAFKA_CREATE_TOPICS", "false")
    assert main(["worker", "--role", "audit", "--max-idle", "0"]) == 0
    assert created == []


def test_topics_prints_what_it_created(fake_kafka, capsys):
    assert main(["topics"]) == 0
    assert capsys.readouterr().out.strip() == "created: a, b"


def test_serve_runs_uvicorn_with_the_factory(monkeypatch):
    import uvicorn

    calls = []
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: calls.append((app, kw)))
    assert main(["serve", "--host", "0.0.0.0", "--port", "9000"]) == 0
    assert calls == [
        ("sqlagent.api:app_from_env", {"factory": True, "host": "0.0.0.0", "port": 9000, "log_level": "info"})
    ]


def test_module_entry_point_exits_with_the_command_status(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["sqlagent", "migrate"])
    sys.modules.pop("sqlagent.__main__", None)
    with pytest.raises(SystemExit) as stop:
        runpy.run_module("sqlagent", run_name="__main__")
    assert stop.value.code == 2
    assert "DATABASE_URL is not set" in capsys.readouterr().err


# ---- model calls -------------------------------------------------------------------------------

URL = "https://api.example.test/v1/x"


@respx.mock
def test_transport_errors_are_retried_with_backoff_then_give_up():
    route = respx.post(URL).mock(side_effect=httpx.ConnectError("refused"))
    sleeps: list[float] = []
    with httpx.Client() as client, pytest.raises(LLMError, match="failed after 3 attempts"):
        post_json(client, URL, headers={}, payload={}, max_retries=2, sleep=sleeps.append)
    assert route.call_count == 3 and sleeps == [0.5, 1.0]


@respx.mock
def test_retry_after_is_honoured_and_a_non_json_body_is_an_error():
    respx.post(URL).mock(
        side_effect=[
            httpx.Response(429, headers={"retry-after": "2"}),
            httpx.Response(503, headers={"retry-after": "later"}),
            httpx.Response(200, content=b"<html>"),
        ]
    )
    sleeps: list[float] = []
    with httpx.Client() as client, pytest.raises(LLMError, match="not JSON"):
        post_json(client, URL, headers={}, payload={}, sleep=sleeps.append)
    # a readable Retry-After wins; an unreadable one falls back to the exponential backoff
    assert sleeps == [2.0, 1.0]


@respx.mock
@pytest.mark.parametrize("content", ["plain text", [1, 2], None])
def test_a_malformed_anthropic_reply_is_an_llm_error(content):
    respx.post("https://api.anthropic.com/v1/messages").mock(
        return_value=httpx.Response(200, json={"content": content, "usage": {}})
    )
    with pytest.raises(LLMError, match="unexpected Anthropic response shape"):
        AnthropicChat("k", sleep=lambda s: None).complete("x", prompt_version="v")


@respx.mock
@pytest.mark.parametrize(
    "body,message",
    [
        ({"data": [{"index": 0}]}, "response shape"),
        ({"data": [{"index": 0, "embedding": ["x"]}]}, "response shape"),
        ({"data": []}, "wrong number or size"),
        ({"data": [{"index": 0, "embedding": [0.1]}]}, "wrong number or size"),
    ],
)
def test_bad_embedding_replies_are_llm_errors(body, message):
    respx.post("https://api.openai.com/v1/embeddings").mock(return_value=httpx.Response(200, json=body))
    with pytest.raises(LLMError, match=message):
        OpenAIEmbedder("k", dim=4, sleep=lambda s: None).embed(["hello"])


# ---- fallbacks ---------------------------------------------------------------------------------


def test_function_name_falls_back_to_the_class_name():
    class Odd(exp.Func):
        @classmethod
        def sql_name(cls):
            raise ValueError("no name")

    assert function_name(exp.Anonymous(this="My_Fn")) == "my_fn"
    assert function_name(exp.Sum(this=exp.column("x"))) == "sum"
    assert function_name(Odd()) == "odd"


def test_runtime_close_keeps_going_when_one_part_fails(make_runtime):
    rt = make_runtime()
    closed = []

    def broken():
        raise RuntimeError("index already gone")

    rt.executor = type("Exec", (), {"close": lambda self: closed.append("executor")})()
    rt.index.close = broken
    rt.store.close = lambda: closed.append("store")
    rt.close()
    assert closed == ["executor", "store"]
