# Regression tests: pin the offline evaluation reports (good and degraded), the chunk ids,
# stand-in vectors and rankings on the committed corpus, and the gate verdicts. A behaviour
# change fails here; regenerate with `make goldens` after reviewing the diff.
#
# Author: Animesh Kumar Dubey

import json

import pytest

from regrag.evaluation import gate
from scripts.regen_goldens import BASELINE, build_all

from ..conftest import FIXTURES

pytestmark = pytest.mark.regression


@pytest.fixture(scope="module")
def current() -> dict:
    return build_all()


def _load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def _diff(a, b, path="") -> list[str]:
    """Readable differences between two JSON values (first few only)."""
    if isinstance(a, dict) and isinstance(b, dict):
        out = []
        for k in sorted(set(a) | set(b)):
            out += _diff(a.get(k), b.get(k), f"{path}.{k}")
        return out
    if isinstance(a, list) and isinstance(b, list) and len(a) == len(b):
        out = []
        for i, (x, y) in enumerate(zip(a, b, strict=True)):
            out += _diff(x, y, f"{path}[{i}]")
        return out
    return [] if a == b else [f"{path}: pinned {a!r}, now {b!r}"]


@pytest.mark.parametrize("name", ["eval_report_good.json", "eval_report_degraded.json"])
def test_eval_report_matches_golden(current, name):
    diffs = _diff(_load(name), json.loads(json.dumps(current[name])))
    assert not diffs, "\n".join(diffs[:20])


def test_headline_numbers(current):
    good = current["eval_report_good.json"]
    assert good["config"]["items"] == 79
    assert good["answers"]["hallucination_rate_residual"] == 0.0
    assert good["answers"]["citation_coverage"] == 1.0
    degraded = current["eval_report_degraded.json"]
    assert degraded["answers"]["hallucination_rate_residual"] > good["answers"]["hallucination_rate_residual"]


def test_corpus_fingerprint_matches_golden(current):
    diffs = _diff(_load("corpus_fingerprint.json"), json.loads(json.dumps(current["corpus_fingerprint.json"])))
    assert not diffs, "\n".join(diffs[:20])


def test_gate_verdicts_against_the_committed_baseline(current):
    baseline = json.loads(BASELINE.read_text(encoding="utf-8"))
    assert gate(current["eval_report_good.json"], baseline)["passed"]
    result = gate(current["eval_report_degraded.json"], baseline)
    assert not result["passed"]
    assert [c["passed"] for c in result["checks"]][1] is False  # the hallucination rule fails


def test_baseline_is_the_good_summary(current):
    assert json.loads(BASELINE.read_text(encoding="utf-8")) == json.loads(json.dumps(current["_baseline"]))
