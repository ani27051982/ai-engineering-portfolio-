# Unit tests of offline evaluation runs, the regression gate, the demo generator and the CLI
# (exit codes 0 pass, 1 gate failed, 2 bad input).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import copy
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from llmobs.cli import main
from llmobs.config import Scenario
from llmobs.demo import plan_request
from llmobs.offline import GateInputError, gate, gate_markdown, report_markdown, run_offline
from llmobs.sdk.exporter import InProcessTransport


def run(platform, items, variant: str, **kw):
    return run_offline(
        variant,
        items,
        platform.shared.variants,
        platform.shared.prices,
        platform.evaluators,
        platform.redactor,
        dataset_name="offline_eval.jsonl",
        **kw,
    )


def test_offline_run_is_reproducible_and_complete(platform, items):
    fixed = datetime(2026, 12, 1, tzinfo=UTC)
    a, b = run(platform, items, "pro", now=fixed), run(platform, items, "pro", now=fixed)
    assert a == b
    assert a["run_id"] == "offline-pro" and a["model"] == "standin-pro" and a["created_at"] == "2026-12-01T00:00:00.000Z"
    assert set(a["by_route"]) == {"extract.invoice", "rag.answer", "support.answer"}
    item = a["items"][0]
    assert {r["evaluator"] for r in item["results"]} == {
        "forbidden_content",
        "pii_leak",
        "refusal",
        "latency_slo",
        "llm_judge",
        "reference_match",
    }
    assert a["summary"]["items"] == 48 and a["summary"]["pass_rate"] == 1.0


def test_offline_spans_show_up_as_traces_in_the_collector(platform, items):
    report = run(platform, items, "lite", transport=InProcessTransport(platform.ingest))
    trace = platform.store.get_trace(report["items"][0]["trace_id"])
    assert len(trace) == 1
    attrs = trace[0].attributes
    assert (attrs["llmobs.run_id"], attrs["llmobs.variant"], trace[0].app) == ("offline-lite", "lite", "offline-eval")


def test_gate_passes_good_and_fails_bad_candidate(platform, items):
    pro, lite, v2 = (run(platform, items, v) for v in ("pro", "lite", "lite-v2"))
    good = gate(pro, v2, platform.shared.gate)
    assert good["passed"] and good["failures"] == []
    names = [c["name"] for c in good["checks"]]
    assert names[0] == "pass_rate" and names[-2:] == ["cost_usd", "latency_p95_ms"]
    assert "evaluator:latency_slo" not in names
    bad = gate(pro, lite, platform.shared.gate)
    assert not bad["passed"] and "evaluator:json_schema" in bad["failures"]
    assert "FAIL" in gate_markdown(bad) and "Offline run" in report_markdown(lite)


def test_gate_ratio_checks_and_bad_input(platform, items):
    pro = run(platform, items, "pro")
    pricey = copy.deepcopy(pro)
    pricey["run_id"] = "offline-pricey"
    pricey["summary"]["cost_usd"] = pro["summary"]["cost_usd"] * 1.5
    verdict = gate(pro, pricey, platform.shared.gate)
    cost = next(c for c in verdict["checks"] if c["name"] == "cost_usd")
    assert cost["change"] == 0.5 and not cost["passed"] and verdict["failures"] == ["cost_usd"]
    other = copy.deepcopy(pro)
    other["dataset"] = "other.jsonl"
    with pytest.raises(GateInputError):
        gate(pro, other, platform.shared.gate)
    with pytest.raises(GateInputError):
        gate(pro, {"items": []}, platform.shared.gate)


def test_demo_plan_is_deterministic(settings, items):
    scenario = Scenario.load(settings.paths.scenario)
    by_route: dict = {}
    for item in items:
        by_route.setdefault(item.route, []).append(item)
    first = [plan_request(scenario, by_route, i) for i in range(scenario.requests)]
    assert [p["item"].id for p in first[:50]] == [plan_request(scenario, by_route, i)["item"].id for i in range(50)]
    apps = {p["app"] for p in first}
    assert apps == {"support-bot", "invoice-extractor", "docs-assistant"}
    spike = [p for p in first if "latency_spike" in p["incidents"]]
    assert spike and all(p["app"] == "support-bot" and 13 * 3600 <= p["offset_s"] < 13 * 3600 + 45 * 60 for p in spike)
    assert first[-1]["offset_s"] == 86340


# ---------------------------------------------------------------- CLI


def test_cli_evals_run_and_gate_exit_codes(tmp_path: Path, monkeypatch):
    for var in ("DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    for variant in ("pro", "lite", "lite-v2"):
        assert main(["evals", "run", "--variant", variant, "--out", str(tmp_path / f"{variant}.json")]) == 0
    base = str(tmp_path / "pro.json")
    assert main(["evals", "gate", "--baseline", base, "--candidate", str(tmp_path / "lite-v2.json")]) == 0
    assert (
        main(
            [
                "evals",
                "gate",
                "--baseline",
                base,
                "--candidate",
                str(tmp_path / "lite.json"),
                "--out",
                str(tmp_path / "gate.json"),
            ]
        )
        == 1
    )
    assert json.loads((tmp_path / "gate.json").read_text())["passed"] is False
    assert main(["evals", "gate", "--baseline", base, "--candidate", str(tmp_path / "missing.json")]) == 2
    (tmp_path / "junk.json").write_text("{")
    assert main(["evals", "gate", "--baseline", base, "--candidate", str(tmp_path / "junk.json")]) == 2
    assert "Offline eval gate: FAIL" in summary.read_text()


def test_cli_demo_writes_summary(tmp_path: Path, monkeypatch):
    for var in ("DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS"):
        monkeypatch.delenv(var, raising=False)
    out = tmp_path / "demo.json"
    assert main(["demo", "--out", str(out)]) == 0
    data = json.loads(out.read_text())
    fired = {t["rule"] for t in data["alert_timeline"] if t["to"] == "firing"}
    assert fired == {
        "invoice-error-rate",
        "pii-leak",
        "support-p95-latency",
        "judge-pass-rate-drop",
        "docs-assistant-daily-budget",
    }
    assert data["requests"] == 1440 and data["exporter"]["dropped"] == 0 and data["exporter"]["rejected"] == 0


def test_cli_reports_missing_services(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    assert main(["migrate"]) == 2
    assert main(["topics"]) == 2
    assert main(["online-evals"]) == 2


def test_cli_sdk_fixture(tmp_path: Path):
    out = tmp_path / "f.json"
    assert main(["sdk-fixture", "--out", str(out)]) == 0
    assert len(json.loads(out.read_text())["spans"]) == 5


def test_cli_healthcheck_reads_the_heartbeat(tmp_path: Path, monkeypatch):
    import os

    from llmobs.bus import heartbeat

    monkeypatch.delenv("LLMOBS_HEARTBEAT_FILE", raising=False)
    assert main(["healthcheck"]) == 0  # one-shot roles set no file
    beat = tmp_path / "hb" / "heartbeat"
    monkeypatch.setenv("LLMOBS_HEARTBEAT_FILE", str(beat))
    assert main(["healthcheck"]) == 1  # the loop never ran
    heartbeat()
    assert main(["healthcheck", "--max-age", "30"]) == 0
    os.utime(beat, (beat.stat().st_atime, beat.stat().st_mtime - 120))
    assert main(["healthcheck", "--max-age", "30"]) == 1
