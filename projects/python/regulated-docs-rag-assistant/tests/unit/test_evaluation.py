# Unit tests for the metric primitives, the golden set loader, the report shape, the gate's six
# rules, generators that the gate must catch, and the service profile (the configured model).
#
# Author: Animesh Kumar Dubey

import copy
import json
import re

import pytest

from regrag.assistant import Assistant
from regrag.citations import AnswerSentence
from regrag.embeddings import EmbeddingError
from regrag.evaluation import (
    EvaluationError,
    build_eval_assistant,
    evaluate,
    format_gate,
    format_report,
    gate,
    load_golden,
    ndcg_at,
    percentile,
    precision_at,
    recall_at,
    reciprocal_rank,
    summary,
)
from regrag.generate import ExtractiveGenerator
from regrag.store import MemoryStore

from ..conftest import GOLDEN, ROOT


def test_metric_primitives():
    ranked, rel = ["a", "b", "c", "d"], {"b", "d"}
    assert recall_at(ranked, rel, 1) == 0 and recall_at(ranked, rel, 3) == 0.5 and recall_at(ranked, rel, 4) == 1
    assert precision_at(ranked, rel, 2) == 0.5
    assert reciprocal_rank(ranked, rel) == 0.5 and reciprocal_rank(["x"], rel) == 0
    assert ndcg_at(["b", "d"], rel) == pytest.approx(1.0)
    assert 0 < ndcg_at(ranked, rel) < 1
    assert percentile([5, 1, 3, 2, 4], 50) == 3 and percentile([1, 2, 3, 4], 95) == 4 and percentile([], 50) == 0


def test_golden_set_shape():
    items = load_golden(GOLDEN)
    assert len(items) == 79
    assert sum(i.answerable for i in items) == 62
    reasons = sorted(i.expected_refusal for i in items if not i.answerable)
    assert reasons.count("NO_EVIDENCE") == 6 and reasons.count("PII_DETECTED") == 3
    assert sum(1 for i in items if i.as_of) == 3


def test_golden_loader_rejects_inconsistent_rows(tmp_path):
    p = tmp_path / "g.jsonl"
    p.write_text(json.dumps({"id": "x", "question": "q", "answerable": True, "expected_chunk_ids": [],
                             "expected_refusal": "NO_EVIDENCE"}) + "\n")
    with pytest.raises(ValueError):
        load_golden(p)


def _report():
    return {"config": {"name": "good", "answer_mode": "hybrid", "generator": "g", "citation_check": True,
                       "embedder": "e", "search_backend": "memory", "items": 2, "answerable": 1, "unanswerable": 1},
            "retrieval": {m: {"recall@1": 0.8, "recall@3": 0.9, "recall@5": 0.95, "recall@10": 1.0,
                              "precision@5": 0.2, "mrr": 0.9, "ndcg@10": 0.9} for m in ("hybrid", "bm25", "dense")},
            "answers": {"citation_precision": 0.9, "citation_recall": 0.9, "citation_coverage": 1.0,
                        "hallucination_rate_pre": 0.0, "hallucination_rate_residual": 0.0, "refusal_precision": 0.8,
                        "refusal_recall": 0.9, "refusal_reason_accuracy": 0.9, "false_refusal_rate": 0.1,
                        "key_fact_recall": 0.75, "answered": 1, "refused": 1},
            "refusals_by_reason": {"NO_EVIDENCE": 1}, "latency_ms": {"p50": 1.0, "p95": 2.0}, "items": []}


def test_gate_passes_on_equal_and_small_changes():
    base = _report()
    cur = copy.deepcopy(base)
    cur["retrieval"]["hybrid"]["recall@5"] = 0.935  # drop 0.015 <= 0.02
    cur["answers"]["hallucination_rate_residual"] = 0.02
    cur["answers"] |= {"hallucination_rate_pre": 0.02, "false_refusal_rate": 0.12, "key_fact_recall": 0.73}
    assert gate(cur, base)["passed"]


@pytest.mark.parametrize("path, value", [
    (("retrieval", "hybrid", "recall@5"), 0.92),
    (("answers", "hallucination_rate_residual"), 0.03),
    (("answers", "hallucination_rate_pre"), 0.03),
    (("answers", "refusal_recall"), 0.89),
    (("answers", "false_refusal_rate"), 0.13),
    (("answers", "key_fact_recall"), 0.72),
])
def test_gate_fails_on_each_rule(path, value):
    base = _report()
    cur = copy.deepcopy(base)
    node = cur
    for p in path[:-1]:
        node = node[p]
    node[path[-1]] = value
    result = gate(cur, base)
    assert not result["passed"] and sum(not c["passed"] for c in result["checks"]) == 1
    assert "FAIL" in format_gate(result)


def test_gate_uses_the_answer_mode_of_each_report():
    base = _report()
    cur = copy.deepcopy(base)
    cur["config"]["answer_mode"] = "bm25"
    cur["retrieval"]["bm25"]["recall@5"] = 0.5
    assert not gate(cur, base)["passed"]


@pytest.mark.parametrize("key, value", [("items", 3), ("answerable", 2), ("unanswerable", 0),
                                        ("corpus_version", "another")])
def test_reports_on_other_data_are_not_compared(key, value):
    base = _report()
    cur = copy.deepcopy(base)
    cur["config"][key] = value
    result = gate(cur, base)
    assert not result["passed"] and not result["comparable"] and result["checks"] == []
    assert "NOT COMPARABLE" in format_gate(result) and key in format_gate(result)


class Tampering:
    """The extractive stand-in with its sentences changed on the way out."""

    name = "tampering"

    def __init__(self, change):
        self.change, self.inner = change, ExtractiveGenerator()

    def generate(self, question, hits, idf):
        out = self.inner.generate(question, hits, idf)
        out.sentences = [t for s in out.sentences for t in self.change(s)]
        return out


NONSENSE = "Purple giraffes orbit the moon nightly."


@pytest.mark.parametrize("change, failing", [
    # every sentence invented: the check removes all of them, so the rate after it stays 0
    (lambda s: [AnswerSentence(NONSENSE, s.markers)],
     {"hallucination_rate_pre", "false_refusal_rate", "key_fact_recall"}),
    # invented sentences beside the real one
    (lambda s: [s] + [AnswerSentence(NONSENSE, s.markers)] * 3, {"hallucination_rate_pre"}),
    # the right sentence with wrong numbers: enough words overlap to pass the check
    (lambda s: [AnswerSentence(re.sub(r"\d+|two|five|six|ten", "ninety", s.text), s.markers)], {"key_fact_recall"}),
])
def test_the_gate_catches_a_generator_that_invents(settings, change, failing):
    a = Assistant(settings, store=MemoryStore(), generator=Tampering(change))
    a.ingest_folder()
    report = evaluate(a, load_golden(GOLDEN), include_items=False)
    baseline = json.loads((ROOT / "baselines" / "baseline.json").read_text(encoding="utf-8"))
    result = gate(report, baseline)
    assert not result["passed"] and {c["metric"] for c in result["checks"] if not c["passed"]} >= failing
    assert report["answers"]["hallucination_rate_residual"] == 0


def test_the_service_profile_keeps_the_configured_generator(settings):
    configured = settings.with_(generator="anthropic", anthropic_api_key="k", ask_mode="bm25", citation_check=False)
    a = build_eval_assistant(configured, "service")
    assert a.generator.name == f"anthropic:{settings.anthropic_model}"
    assert a.settings.ask_mode == "bm25" and a.settings.citation_check is False
    assert build_eval_assistant(configured, "good").generator.name == "extractive-stand-in"


def test_an_evaluation_without_embeddings_stops(settings):
    a = build_eval_assistant(settings, "good")

    def down(_texts):
        raise EmbeddingError("down")

    a.embedder.embed = down
    with pytest.raises(EvaluationError, match="ranked by keywords only"):
        evaluate(a, load_golden(GOLDEN))


def test_summary_and_table():
    r = _report()
    assert "items" not in summary(r) and "latency_ms" not in summary(r)
    text = format_report(r)
    assert "recall@5" in text and "hallucination_rate_residual" in text and "p95" in text
