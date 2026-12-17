# Author: Animesh Kumar Dubey

"""End-to-end CLI: run, gate, compare, baseline, validate and exit codes."""

import json

from evalh.cli import main
from tests.conftest import BASELINE_PATH, SUITE_PATH

STUB = {"LLM_PROVIDER": "stub"}


def test_demo_passes_gate_against_committed_baseline(tmp_path, capsys):
    code = main(["run", str(SUITE_PATH), "--target", "demo", "--out", str(tmp_path),
                 "--baseline", str(BASELINE_PATH)], STUB)
    out = capsys.readouterr().out
    assert code == 0 and "Gate: PASS" in out and "Pass rate 1.000 (54/54 trials)" in out
    assert {p.name for p in tmp_path.iterdir()} == {"results.json", "summary.md", "junit.xml"}


def test_regressed_agent_fails_gate(tmp_path, capsys):
    summary_file = tmp_path / "step_summary.md"
    code = main(["run", str(SUITE_PATH), "--target", "demo-regressed", "--out", str(tmp_path / "r"),
                 "--baseline", str(BASELINE_PATH)], {**STUB, "GITHUB_STEP_SUMMARY": str(summary_file)})
    out = capsys.readouterr().out
    assert code == 1 and "Gate: FAIL" in out
    assert "critical case refund-outside-window passed in the baseline" in out
    assert "## Regression gate: FAIL" in summary_file.read_text()


def test_compare_and_baseline_commands(tmp_path, capsys):
    run_dir = tmp_path / "run"
    assert main(["run", str(SUITE_PATH), "--target", "demo-regressed", "--trials", "1", "--out", str(run_dir)],
                STUB) == 0
    results = str(run_dir / "results.json")
    assert main(["compare", results, str(BASELINE_PATH)], STUB) == 1
    new_base = tmp_path / "base.json"
    assert main(["baseline", "--from-results", results, "--out", str(new_base)], STUB) == 0
    assert main(["compare", results, str(new_base)], STUB) == 0
    base = json.loads(new_base.read_text())
    assert base["target"] == "demo-regressed" and "trial_results" not in base["cases"][0]
    assert "Wrote baseline" in capsys.readouterr().out


def test_committed_baseline_matches_a_fresh_run(tmp_path):
    fresh = tmp_path / "fresh.json"
    assert main(["baseline", str(SUITE_PATH), "--target", "demo", "--out", str(fresh)], STUB) == 0
    assert json.loads(fresh.read_text()) == json.loads(BASELINE_PATH.read_text())


def test_usage_errors_exit_2(tmp_path, capsys):
    bad = tmp_path / "bad.yaml"
    bad.write_text("suite: x\ncases:\n  - id: a\n    input: hi\n    checks: [{type: max_tool_calls, value: -1}]\n")
    assert main(["validate", str(bad)], STUB) == 2
    assert "cases[0](id=a).checks[0].value: Input should be greater than or equal to 0" in capsys.readouterr().err
    assert main(["run", str(SUITE_PATH), "--target", "nope", "--out", str(tmp_path)], STUB) == 2
    assert main(["run", str(SUITE_PATH), "--out", str(tmp_path)], {"LLM_PROVIDER": "openai"}) == 2
    assert "needs OPENAI_API_KEY" in capsys.readouterr().err
    assert main(["validate", str(SUITE_PATH)], STUB) == 0
