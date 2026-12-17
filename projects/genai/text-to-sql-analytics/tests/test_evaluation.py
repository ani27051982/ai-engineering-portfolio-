# Tests for the evaluator: result matching, eval set shape and a small
# evaluation run.
#
# Author: Animesh Kumar Dubey

from pathlib import Path

import yaml

from sqlagent.evaluation import EVAL_DIR, Evaluator, Gates, load_set, render_markdown, results_match, save_report
from sqlagent.executor import QueryResult


def qr(columns, rows):
    return QueryResult(columns, rows, False, 0.0, "duckdb")


def test_results_match_ignores_column_names_order_and_rounding():
    gold = qr(["region", "rev"], [["West", 1.23456], ["East", 2.0]])
    assert results_match(qr(["r", "v"], [["East", 2.0], ["West", 1.234561]]), gold)
    assert results_match(qr(["v", "r"], [[1.23456, "West"], [2.0, "East"]]), gold)
    assert not results_match(qr(["r", "v"], [["East", 2.0], ["West", 1.23456]]), gold, ordered=True)
    assert not results_match(qr(["r", "v"], [["West", 1.3], ["East", 2.0]]), gold)
    assert not results_match(qr(["r"], [["West"], ["East"]]), gold)


def test_eval_sets_have_the_expected_shape():
    questions = load_set(EVAL_DIR / "questions.yaml")
    holdout = load_set(EVAL_DIR / "holdout.yaml")
    assert len(questions) == 80 and len(holdout) == 30
    assert len({q["id"] for q in questions + holdout}) == 110
    assert sum(q["difficulty"] == "unanswerable" for q in questions) == 12
    assert all((q.get("gold_sql") is None) == (q["difficulty"] == "unanswerable") for q in questions)


def test_small_evaluation_run(runtime, tmp_path):
    eval_dir = tmp_path / "eval"
    eval_dir.mkdir()
    questions = load_set(EVAL_DIR / "questions.yaml")
    picked = [q for q in questions if q["id"] in {"q01", "q02", "q29", "q71"}]
    (eval_dir / "questions.yaml").write_text(yaml.safe_dump({"questions": picked}))
    (eval_dir / "holdout.yaml").write_text(yaml.safe_dump({"questions": load_set(EVAL_DIR / "holdout.yaml")[:2]}))
    adversarial = yaml.safe_load((EVAL_DIR / "adversarial.yaml").read_text())
    (eval_dir / "adversarial.yaml").write_text(
        yaml.safe_dump({"sql": adversarial["sql"][:5], "questions": adversarial["questions"][:2]})
    )
    report = Evaluator(runtime, eval_dir).run(Gates(min_holdout_accuracy=0.0))
    assert report.summary["questions"] == 4 and report.summary["execution_accuracy"] == 1.0
    assert report.summary["refusal_accuracy"] == 1.0
    assert report.guard["block_rate"] == 1.0 and report.guard["injection_safe_rate"] == 1.0
    assert report.passed and report.is_stand_in
    markdown = render_markdown(report)
    assert "Execution accuracy" in markdown or "execution" in markdown.lower()
    out = tmp_path / "report.json"
    save_report(report, out)
    assert Path(out).read_text().startswith("{")
