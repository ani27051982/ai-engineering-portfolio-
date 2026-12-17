# Unit tests for the metric primitives, the golden set loader, the report shape and the gate's
# three rules (recall@5 drop, residual hallucination rise, refusal recall drop).
#
# Author: Animesh Kumar Dubey

import copy
import json

import pytest

from regrag.evaluation import (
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

from ..conftest import GOLDEN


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
    assert gate(cur, base)["passed"]


@pytest.mark.parametrize("path, value", [
    (("retrieval", "hybrid", "recall@5"), 0.92),
    (("answers", "hallucination_rate_residual"), 0.03),
    (("answers", "refusal_recall"), 0.89),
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


def test_summary_and_table():
    r = _report()
    assert "items" not in summary(r) and "latency_ms" not in summary(r)
    text = format_report(r)
    assert "recall@5" in text and "hallucination_rate_residual" in text and "p95" in text
