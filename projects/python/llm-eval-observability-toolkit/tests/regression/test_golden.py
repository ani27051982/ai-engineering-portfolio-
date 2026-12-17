# Regression tests: the offline reports, gate verdicts, demo-day alert timeline, metrics and one
# trace must equal the committed golden files, so any behaviour change fails CI until the goldens
# are regenerated on purpose (make goldens) and the diff is reviewed.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json

import pytest

from tests.regression.golden import GOLDEN_DIR, build_all

pytestmark = pytest.mark.regression

NAMES = ["offline_pro", "offline_lite", "offline_lite-v2", "gate_lite-v2", "gate_lite", "demo_day", "demo_trace_0"]


@pytest.fixture(scope="module")
def outputs():
    return json.loads(json.dumps(build_all()))  # through JSON, as the files were written


@pytest.mark.parametrize("name", NAMES)
def test_matches_golden(outputs, name):
    golden = json.loads((GOLDEN_DIR / f"{name}.json").read_text(encoding="utf-8"))
    assert outputs[name] == golden, f"{name} changed; run `make goldens` and review the diff if intended"


def test_gate_verdicts_in_goldens(outputs):
    assert outputs["gate_lite-v2"]["passed"] is True
    assert outputs["gate_lite"]["passed"] is False


def test_every_alert_rule_fires_on_the_demo_day(outputs):
    fired = {t["rule"] for t in outputs["demo_day"]["alert_timeline"] if t["to"] == "firing"}
    assert len(fired) == 5
