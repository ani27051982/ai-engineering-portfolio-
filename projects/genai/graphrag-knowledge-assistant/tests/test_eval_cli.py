# Tests for the evaluation set, scoring and gate, graph exports and the CLI
# commands.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import xml.etree.ElementTree as ET

import pytest

from graphrag_kb.cache import MemoryCache
from graphrag_kb.cli import main
from graphrag_kb.evaluation import Question, check_gate, evaluate, load_questions, render_markdown, score_question
from graphrag_kb.export import export_graphml, export_json
from graphrag_kb.query.engine import QueryResult
from graphrag_kb.runtime import build_runtime
from scripts import generate_corpus

from .conftest import CORPUS, QUESTIONS, offline_settings


def test_corpus_and_questions_match_the_generator():
    assert generate_corpus.check(generate_corpus.render_all()) == []


def test_question_set_shape():
    questions = load_questions(QUESTIONS)
    types = {q.type for q in questions}
    assert types == {"single_hop", "multi_hop", "global", "unanswerable"}
    assert 40 <= len(questions) <= 60
    docs = {p.stem for p in CORPUS.glob("*.md")}
    for q in questions:
        assert set(q.supporting_docs) <= docs
        assert q.answerable == (q.type != "unanswerable") and (q.gold_facts or not q.answerable)


def test_score_question():
    q = Question("x", "single_hop", "Who?", ["Dana Whitlock", "Payments"], ["team-payments"])
    result = QueryResult("Who?", "local", "explicit", "", "Dana Whitlock leads it [1].", False, None, 0.9)
    score = score_question(q, "local", result)
    assert score.fact_recall == 0.5 and score.evidence_recall == 0.0 and score.refusal_correct
    unanswerable = Question("u", "unanswerable", "?", [], [], answerable=False)
    refused = QueryResult("?", "naive", "heuristic", "", "Not found in the documents.", True, "low", 0.1)
    assert score_question(unanswerable, "naive", refused).refusal_correct


def test_evaluate_and_gate(indexed):
    questions = load_questions(QUESTIONS)
    report = evaluate(indexed.engine, questions, modes=("local", "auto"))
    assert set(report.overall) == {"local", "auto"}
    assert report.overall["auto"].fact_recall >= 0.8
    assert report.overall["auto"].citation_validity == 1.0
    assert check_gate(report, 0.8, 0.8) == []
    assert check_gate(report, 1.01, None)
    md = render_markdown(report)
    assert "| auto |" in md and "single_hop" in md


def test_export_formats(indexed):
    data = json.loads(export_json(indexed.store))
    assert len(data["nodes"]) == indexed.store.stats()["entities"] and data["links"]
    root = ET.fromstring(export_graphml(indexed.store))
    ns = "{http://graphml.graphdrawing.org/xmlns}"
    assert len(root.findall(f".//{ns}node")) == len(data["nodes"])


def test_cli_index_query_stats_export(tmp_path, capsys):
    snap = str(tmp_path / "g.json")
    assert main(["--snapshot", snap, "index", "--corpus", str(CORPUS), "--json"]) == 0
    first = json.loads(capsys.readouterr().out)
    assert first["run"]["docs_extracted"] == 46
    assert main(["--snapshot", snap, "index", "--corpus", str(CORPUS), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["run"]["docs_extracted"] == 0
    assert main(["--snapshot", snap, "query", "Who leads the team that owns the Ledger API?", "--json"]) == 0
    answer = json.loads(capsys.readouterr().out)
    assert "Dana Whitlock" in answer["answer"] and answer["entity_path"]
    assert main(["--snapshot", snap, "stats"]) == 0
    assert json.loads(capsys.readouterr().out)["documents"] == 46
    out = tmp_path / "graph.graphml"
    assert main(["--snapshot", snap, "export-graph", "--out", str(out)]) == 0
    assert out.read_text().startswith("<?xml")


def test_cli_eval_gate(tmp_path, capsys):
    snap = str(tmp_path / "g.json")
    code = main(
        [
            "--snapshot",
            snap,
            "eval",
            "--index-corpus",
            str(CORPUS),
            "--modes",
            "auto",
            "--min-fact-recall",
            "0.8",
            "--out",
            str(tmp_path / "r.json"),
        ]
    )
    assert code == 0 and "gate: passed" in capsys.readouterr().out
    assert json.loads((tmp_path / "r.json").read_text())["overall"]["auto"]["questions"] == 48
    assert main(["--snapshot", snap, "eval", "--modes", "auto", "--min-fact-recall", "1.01"]) == 1


def test_cli_commands_that_need_services(capsys):
    assert main(["migrate"]) == 2
    assert main(["worker"]) == 2


@pytest.mark.parametrize("command", [["index", "--prune", "--corpus"], ["eval", "--index-corpus"]])
def test_a_wrong_corpus_folder_deletes_nothing(tmp_path, capsys, command):
    snap = str(tmp_path / "g.json")
    assert main(["--snapshot", snap, "index", "--corpus", str(CORPUS)]) == 0
    assert main(["--snapshot", snap, *command, str(tmp_path / "nope")]) == 2
    assert "no *.md documents" in capsys.readouterr().err
    assert main(["--snapshot", snap, "stats"]) == 0
    assert json.loads(capsys.readouterr().out)["documents"] == 46


def test_eval_writes_the_report_that_the_api_serves(tmp_path, monkeypatch):
    report = tmp_path / "var" / "report.json"
    monkeypatch.setenv("KG_EVAL_REPORT", str(report))
    snap = str(tmp_path / "g.json")
    assert main(["--snapshot", snap, "eval", "--index-corpus", str(CORPUS), "--modes", "naive"]) == 0  # no gate asked
    assert json.loads(report.read_text())["overall"]["naive"]["questions"] == 48


def test_retrieval_recall_reads_the_chunks_not_the_answer(indexed):
    questions = [q for q in load_questions(QUESTIONS) if q.type == "multi_hop"]
    five = evaluate(indexed.engine, questions, ("naive",)).overall["naive"]
    wide = build_runtime(offline_settings(naive_top_k=20), store=indexed.store, cache=MemoryCache())
    twenty = evaluate(wide.engine, questions, ("naive",)).overall["naive"]
    assert (five.fact_recall, five.retrieval_recall) == (0.0, 0.278)
    assert twenty.retrieval_recall == 0.806 and twenty.fact_recall < 0.2


def test_a_failed_document_makes_index_exit_1(tmp_path, monkeypatch, capsys):
    from graphrag_kb.extraction import PatternExtractor

    real = PatternExtractor.extract

    def extract(self, chunk, doc):
        if doc.doc_id == "team-search":
            raise ValueError("cannot be read")
        return real(self, chunk, doc)

    monkeypatch.setattr(PatternExtractor, "extract", extract)
    assert main(["--snapshot", str(tmp_path / "g.json"), "index", "--corpus", str(CORPUS)]) == 1
    captured = capsys.readouterr()
    assert "FAILED team-search: cannot be read" in captured.err and "45 of 46" in captured.out
