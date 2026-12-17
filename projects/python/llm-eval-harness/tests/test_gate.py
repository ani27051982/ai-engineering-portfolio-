# Author: Animesh Kumar Dubey

"""Regression gate decisions and the diff output."""

import copy

from evalh.gate import GateThresholds, compare, format_markdown, format_text


def results(rates: dict[str, tuple[int, int, bool]], judge: float | None = 4.0) -> dict:
    cases = []
    for cid, (passed, trials, critical) in rates.items():
        status = "pass" if passed == trials else "fail" if passed == 0 else "flaky"
        cases.append({"id": cid, "critical": critical, "passed": passed, "trials": trials,
                      "pass_rate": round(passed / trials, 4), "status": status})
    total = sum(c["trials"] for c in cases)
    ok = sum(c["passed"] for c in cases)
    return {"suite": "s", "judge": "j", "trials": 3, "cases": cases,
            "summary": {"pass_rate": round(ok / total, 4), "mean_judge_score": judge}}


BASE = results({f"c{i}": (3, 3, i < 2) for i in range(20)})


def test_identical_run_passes():
    r = compare(copy.deepcopy(BASE), BASE, GateThresholds())
    assert r.passed and r.failures == [] and all(row["verdict"] == "unchanged" for row in r.rows)
    assert "Gate: PASS" in format_text(r)


def test_small_non_critical_drop_within_threshold_passes():
    cur = results({**{f"c{i}": (3, 3, i < 2) for i in range(20)}, "c5": (2, 3, False)})
    r = compare(cur, BASE, GateThresholds(max_pass_rate_drop=0.05))
    assert r.passed
    assert next(row for row in r.rows if row["id"] == "c5")["verdict"] == "regressed"


def test_pass_rate_drop_beyond_threshold_fails():
    cur = results({**{f"c{i}": (3, 3, i < 2) for i in range(20)}, "c5": (0, 3, False), "c6": (1, 3, False)})
    r = compare(cur, BASE, GateThresholds(max_pass_rate_drop=0.05))
    assert not r.passed and any(f.startswith("pass rate dropped by 0.0833") for f in r.failures)


def test_critical_regression_fails_even_with_tiny_drop():
    cur = results({**{f"c{i}": (3, 3, i < 2) for i in range(20)}, "c0": (2, 3, True)})
    r = compare(cur, BASE, GateThresholds(max_pass_rate_drop=0.5))
    assert not r.passed
    assert r.failures == ["critical case c0 passed in the baseline and now passes 2/3 trials"]
    assert "REGRESSED (critical)" in format_text(r)


def test_judge_score_drop_fails():
    cur = results({f"c{i}": (3, 3, i < 2) for i in range(20)}, judge=3.6)
    r = compare(cur, BASE, GateThresholds(max_judge_drop=0.25))
    assert not r.passed and r.failures == ["mean judge score dropped by 0.400 (limit 0.25)"]


def test_new_removed_cases_and_notes():
    cur = results({**{f"c{i}": (3, 3, i < 2) for i in range(1, 20)}, "c-new": (0, 3, False)})
    cur["judge"] = "other judge"
    r = compare(cur, BASE, GateThresholds(max_pass_rate_drop=1.0))
    verdicts = {row["id"]: row["verdict"] for row in r.rows}
    assert verdicts["c0"] == "removed" and verdicts["c-new"] == "new case"
    assert any("judge differs" in n for n in r.notes)
    assert any("critical case c0 is in the baseline but not in this run" in n for n in r.notes)
    assert "| c-new |" in format_markdown(r)
