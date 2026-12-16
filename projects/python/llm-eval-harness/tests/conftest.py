from __future__ import annotations

from pathlib import Path

import pytest

from evalh.suite import load_suite
from evalh.trace import ToolCall, Trace

ROOT = Path(__file__).resolve().parents[1]
SUITE_PATH = ROOT / "suites" / "support_agent.yaml"
BASELINE_PATH = ROOT / "baselines" / "support_agent.json"


@pytest.fixture(scope="session")
def demo_suite():
    return load_suite(SUITE_PATH)


@pytest.fixture
def make_trace():
    def _make(output: str = "", calls: list[tuple[str, dict]] | None = None, **kw) -> Trace:
        return Trace(output=output, tool_calls=[ToolCall(n, a) for n, a in (calls or [])], **kw)

    return _make


def comparable(results: dict) -> dict:
    """A run without what legitimately differs between two runs: timestamps, latencies, transport details."""
    import copy

    r = copy.deepcopy(results)
    for key in ("created_at", "concurrency", "distributed"):
        r.pop(key, None)
    r["summary"].pop("latency_ms", None)
    for case in r["cases"]:
        case.pop("mean_latency_ms", None)
        for trial in case["trial_results"]:
            trial["trace"].pop("latency_ms", None)
            for check in trial["checks"]:
                if check["type"] == "max_latency_ms":
                    check.pop("reason", None)
    return r
