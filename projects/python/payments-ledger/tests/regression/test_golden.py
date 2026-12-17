# Regression tests: run the seeded in-process demo and compare its outputs with the goldens
# in tests/fixtures/golden and the committed settlement files in data/. Any change in
# behaviour (state machine, fees, postings, reconciliation, events) fails here.
#
# Regenerate after an intended change:
#     UPDATE_GOLDENS=1 python -m pytest tests/regression
#     python -m ledger.demo --write-data data
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest

from ledger.demo import in_process_client, run_demo
from ledger.money import capture_fee

pytestmark = pytest.mark.regression

ROOT = Path(__file__).resolve().parents[2]
GOLDEN = ROOT / "tests" / "fixtures" / "golden"
UPDATE = os.getenv("UPDATE_GOLDENS") == "1"


def check(name: str, actual: Any) -> None:
    path = GOLDEN / name
    text = json.dumps(actual, indent=2, sort_keys=True) + "\n"
    if UPDATE or not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        if not UPDATE:
            pytest.fail(f"golden {name} did not exist; written, re-run the tests")
    assert json.loads(path.read_text(encoding="utf-8")) == actual, f"{name} differs from its golden"


@pytest.fixture(scope="module")
def demo():
    client, runtime = in_process_client(seed=42)
    result = run_demo(client, seed=42, payments=200)
    result["outbox_published"] = runtime.relay.drain()
    result["statements"] = {
        m: runtime.service.statements(m) for m in ("acme-books", "nimbus-cafe", "orbit-games", "zephyr-travel")
    }
    result["metrics"] = {
        name: {
            ",".join(f"{k}={v}" for k, v in labels): value
            for labels, value in sorted(runtime.metrics._values.get(name, {}).items())
        }
        for name in (
            "ledger_transactions_total",
            "ledger_reconciliation_outcomes_total",
            "ledger_idempotent_replays_total",
            "ledger_idempotency_conflicts_total",
            "ledger_state_conflicts_total",
            "ledger_reconciliations_total",
        )
    }
    result["verify_balances"] = runtime.service.verify_balances()
    return result


def test_settlement_files_match_the_committed_samples(demo):
    for name in ("day1", "day2"):
        committed = (ROOT / "data" / f"settlement-{name}.csv").read_text(encoding="utf-8")
        assert demo["settlement_files"][name] == committed, f"data/settlement-{name}.csv is stale"


def test_reconciliation_reports(demo):
    check("reconciliation_day1.json", demo["reports"][0])
    check("reconciliation_day2.json", demo["reports"][1])
    assert demo["rerun_identical"] is True
    summary = demo["reports"][1]["summary"]
    assert all(summary[k] > 0 for k in summary), "the day 2 sample must exercise every outcome"


def test_trial_balance(demo):
    check("trial_balance.json", demo["trial_balance"])
    assert demo["trial_balance"]["balanced"] is True
    assert demo["verify_balances"] == []


def test_demo_summary_and_metrics(demo):
    summary = {
        k: demo[k]
        for k in (
            "payments",
            "states",
            "requests",
            "simulated_timeouts",
            "idempotent_replays",
            "conflicts_409",
            "key_reused_422",
            "outbox_published",
            "metrics",
        )
    }
    check("demo_summary.json", summary)
    assert demo["idempotent_replays"] == demo["simulated_timeouts"]


def test_statement_projection(demo):
    check("statements.json", demo["statements"])


def test_fee_table():
    amounts = (1, 99, 100, 150, 250, 999, 1_000, 10_000, 12_345, 1_000_000)
    fees = {
        f"{bps}/{fixed}": [capture_fee(a, bps, fixed) for a in amounts]
        for bps, fixed in ((290, 30), (250, 25), (340, 0), (199, 500), (0, 0))
    }
    check("fee_table.json", {"amounts": list(amounts), "fees": fees})
