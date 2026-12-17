# Builds the outputs pinned by the regression tests (offline reports, gate verdicts, the demo day's
# alert timeline, metrics and one trace) from the committed sample data, without the fields that
# legitimately change between runs (wall-clock times). `python -m tests.regression.golden` rewrites
# the golden files; review the diff before committing it.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from llmobs.aggregation import metrics_summary, trace_detail
from llmobs.alerts import alert_dict
from llmobs.config import Scenario, SharedConfig, load_dataset
from llmobs.demo import run_demo
from llmobs.offline import gate, run_offline
from llmobs.platform import Platform
from llmobs.settings import Settings
from llmobs.util import DeterministicIds, parse_iso

GOLDEN_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "golden"
VARIANTS = ("pro", "lite", "lite-v2")


def _strip_evaluated_at(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _strip_evaluated_at(v) for k, v in value.items() if k != "evaluated_at"}
    if isinstance(value, list):
        return [_strip_evaluated_at(v) for v in value]
    return value


def build_all(platform: Platform | None = None) -> dict[str, Any]:
    settings = Settings.from_env({})
    platform = platform or Platform.build(settings, shared=SharedConfig.load(settings.paths))
    items = load_dataset(settings.paths.dataset)
    out: dict[str, Any] = {}
    reports = {}
    for variant in VARIANTS:
        report = run_offline(
            variant,
            items,
            platform.shared.variants,
            platform.shared.prices,
            platform.evaluators,
            platform.redactor,
            dataset_name="offline_eval.jsonl",
            now=datetime(2026, 12, 1, tzinfo=UTC),
        )
        reports[variant] = report
        out[f"offline_{variant}"] = report
    out["gate_lite-v2"] = gate(reports["pro"], reports["lite-v2"], platform.shared.gate)
    out["gate_lite"] = gate(reports["pro"], reports["lite"], platform.shared.gate)

    scenario = Scenario.load(settings.paths.scenario)
    summary = run_demo(platform, scenario, items)
    summary.pop("timings_s")
    summary["alerts"] = [alert_dict(a) for a in platform.store.list_alerts()]
    summary["metrics_1d_by_route"] = metrics_summary(platform.store, "1d", "route")
    summary["metrics_1d_by_model"] = metrics_summary(platform.store, "1d", "model")
    summary["metrics_1h_by_model_at_13_30"] = metrics_summary(platform.store, "1h", "model", parse_iso("2026-12-01T13:30:00Z"))
    out["demo_day"] = summary
    first_trace = DeterministicIds(scenario.name).trace_id()
    out["demo_trace_0"] = _strip_evaluated_at(trace_detail(platform.store, first_trace))
    return out


def write_all() -> list[Path]:
    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    written = []
    for name, data in build_all().items():
        path = GOLDEN_DIR / f"{name}.json"
        path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        written.append(path)
    return written


if __name__ == "__main__":
    for p in write_all():
        print(p)
