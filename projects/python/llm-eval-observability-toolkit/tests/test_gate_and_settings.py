# The gate on reports it cannot judge, offline runs sent to a collector, the exit codes of the CLI
# (2 bad input or configuration, 3 a service is unreachable) and the checks of settings and rule
# files at the start, so a mistake stops the process with the field named.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from llmobs.cli import main
from llmobs.config import AlertConfig, ConfigError, EvaluatorConfig
from llmobs.offline import GateInputError, gate, gate_markdown, run_offline
from llmobs.sdk.exporter import InProcessTransport
from llmobs.settings import Settings
from tests.test_cli_commands import offline  # noqa: F401  (autouse: no service variable is set)

DEAD = "http://127.0.0.1:1"


def run(platform, items, variant="pro", **kw):
    shared = platform.shared
    return run_offline(
        variant,
        items,
        shared.variants,
        shared.prices,
        platform.evaluators,
        platform.redactor,
        dataset_name="offline_eval.jsonl",
        **kw,
    )


# ---------------------------------------------------------------- gate


def test_an_unknown_cost_never_passes(platform, items):
    pro = run(platform, items)
    unpriced = copy.deepcopy(pro)
    unpriced["summary"]["cost_usd"] = None
    for baseline, candidate in ((pro, unpriced), (unpriced, pro), (unpriced, unpriced)):
        verdict = gate(baseline, candidate, platform.shared.gate)
        assert verdict["failures"] == ["cost_usd"]
        cost = next(c for c in verdict["checks"] if c["name"] == "cost_usd")
        assert cost["change"] is None and "| cost_usd |" in gate_markdown(verdict)
    free = copy.deepcopy(pro)
    free["summary"]["cost_usd"] = 0
    assert gate(free, pro, platform.shared.gate)["passed"]  # a real 0 is a number


def test_one_unpriced_item_makes_the_total_unknown(platform, items):
    from llmobs.offline import _summary

    rows = run(platform, items[:2])["items"]
    rows[0]["cost_usd"] = None
    assert _summary(rows)["cost_usd"] is None


def test_other_items_cannot_be_compared(platform, items):
    pro, lite = run(platform, items), run(platform, items[:3], "lite")
    with pytest.raises(GateInputError, match="different items"):
        gate(pro, lite, platform.shared.gate)
    swapped = copy.deepcopy(pro)
    swapped["items"][0]["id"] = "someone-else"
    with pytest.raises(GateInputError, match="different items"):
        gate(pro, swapped, platform.shared.gate)
    old = {k: v for k, v in pro.items() if k != "items"}  # a report without ids: the count has to do
    assert gate(old, pro, platform.shared.gate)["passed"]


@pytest.mark.parametrize("field", ["items", "pass_rate", "evaluators", "cost_usd", "latency_ms"])
def test_a_report_without_a_needed_number_is_bad_input(platform, items, tmp_path: Path, field):
    pro = run(platform, items[:2])
    broken = copy.deepcopy(pro)
    del broken["summary"][field]
    for name, report in (("pro", pro), ("broken", broken)):
        (tmp_path / f"{name}.json").write_text(json.dumps(report))
    paths = [str(tmp_path / "pro.json"), str(tmp_path / "broken.json")]
    assert main(["evals", "gate", "--baseline", paths[0], "--candidate", paths[1]]) == 2
    assert main(["evals", "gate", "--baseline", paths[1], "--candidate", paths[0]]) == 2


# ---------------------------------------------------------------- offline runs and a collector


def test_a_second_run_is_a_new_set_of_traces_and_stays_out_of_live_numbers(platform, items):
    from datetime import UTC, datetime

    from llmobs.aggregation import metrics_summary

    transport, day = InProcessTransport(platform.ingest), datetime(2026, 12, 1, tzinfo=UTC)
    first = run(platform, items, transport=transport, now=day)
    second = run(platform, items, transport=transport, now=day.replace(hour=1))
    assert first["run_id"] == second["run_id"] == "offline-pro"
    ids = {i["trace_id"] for r in (first, second) for i in r["items"]}
    assert len(ids) == 96 and all(platform.store.get_trace(t) for t in ids)
    assert platform.metrics.spans_duplicate._value.get() == 0
    assert metrics_summary(platform.store, "1d", "route", day.replace(hour=2))["groups"] == []
    alone = run(platform, items, now=day)  # without a collector the ids of the goldens stay
    assert alone["items"][0]["trace_id"] == run(platform, items)["items"][0]["trace_id"] not in ids


# ---------------------------------------------------------------- exit codes


@pytest.mark.parametrize(
    ("command", "env", "code"),
    [
        (["demo", "--collector", DEAD], {}, 3),
        (["evals", "run", "--variant", "pro", "--collector", DEAD], {}, 3),
        (["migrate"], {"DATABASE_URL": "postgresql://u:p@127.0.0.1:1/x"}, 3),
        (["migrate"], {"DATABASE_URL": "nonsense"}, 2),
        (["serve"], {"LLMOBS_INGEST_RATE_PER_MIN": "abc"}, 2),
        (["serve"], {"LLMOBS_ALERTS_SCHEDULE": "maybe"}, 2),
        (["serve"], {"LLMOBS_JUDGE": "anthropic"}, 2),
        (["serve"], {"LLMOBS_JUDGE": "gpt"}, 2),
        (["serve"], {"KAFKA_COMPRESSION_TYPE": ""}, 2),
        (["serve"], {"REDIS_URL": "nonsense"}, 2),
        (["serve"], {"LLMOBS_PRICES_FILE": "/no/such/file.yaml"}, 2),
        (["alerts", "evaluate", "--at", "noon"], {}, 2),
        (["evals", "run", "--variant", "pro", "--dataset", "/no/such/file"], {}, 2),
    ],
)
def test_exit_codes(monkeypatch, tmp_path: Path, command, env, code):
    import uvicorn

    monkeypatch.setattr(uvicorn, "run", lambda *a, **kw: None)
    for name, text in env.items():
        monkeypatch.setenv(name, text)
    assert main(command) == code


def test_a_mistake_in_the_code_is_not_reported_as_an_outage(monkeypatch):
    from llmobs import cli

    def bug(args, settings):
        raise KeyError("x")

    monkeypatch.setattr(cli, "cmd_sdk_fixture", bug)
    with pytest.raises(KeyError):
        main(["sdk-fixture"])


def test_a_refused_key_is_the_callers_mistake():
    import httpx

    from llmobs.cli import exit_code_for
    from llmobs.store.migrate import MigrationError

    request = httpx.Request("POST", "http://c")
    codes = {s: exit_code_for(httpx.HTTPStatusError("x", request=request, response=httpx.Response(s))) for s in (401, 429, 503)}
    assert codes == {401: 2, 429: 3, 503: 3} and exit_code_for(MigrationError("changed")) == 2


def test_an_unreachable_broker_is_exit_code_3(monkeypatch):
    from confluent_kafka import KafkaError, KafkaException

    import llmobs.bus as bus

    def away(*args, **kwargs):
        raise KafkaException(KafkaError(KafkaError._TRANSPORT))

    monkeypatch.setattr(bus, "ensure_topics", away)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
    assert main(["topics"]) == 3


def test_topics_check_only_creates_nothing(monkeypatch):
    import llmobs.bus as bus

    created = []
    monkeypatch.setattr(bus, "ensure_topics", lambda *a, create, **kw: created.append(create) or [])
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
    assert main(["topics", "--check-only"]) == 0 and main(["topics"]) == 0
    assert created == [False, True]


# ---------------------------------------------------------------- rule files


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("max_drop: 0.15", "max_drops: 0.15", "judge-pass-rate-drop: missing max_drop"),
        ("min_samples: 10", "min_sample: 10", "judge-pass-rate-drop: unknown min_sample"),
        ("evaluator: llm_judge", "evaluator: llm_jugde", "judge-pass-rate-drop: unknown evaluator"),
        ("severity: critical", "severity: urgent", "severity must be one of"),
        ("window: 1h", "window: one hour", "bad duration"),
    ],
)
def test_a_mistake_in_a_rule_stops_the_start(settings, tmp_path: Path, old, new, message):
    text = settings.paths.alert_rules.read_text()
    assert old in text
    path = tmp_path / "rules.yaml"
    path.write_text(text.replace(old, new))
    with pytest.raises(ConfigError, match=message) as err:
        AlertConfig.load(path)
    assert "rules.yaml" in str(err.value)


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("latency_slo_ms: 1500", "latency_slo: 1500", "route extract.invoice: unknown latency_slo"),
        ("    latency_slo_ms: 1500\n", "", "uses latency_slo but has no latency_slo_ms"),
        ("evaluators: [json_schema, pii_leak", "evaluators: [json_shema, pii_leak", "unknown evaluators"),
        ("judge_pass_score: 4", "judge_pass_score: 6", "judge_pass_score"),
        ("default_evaluators: [", "default_evaluators: [groundedness, ", "need the settings of a route"),
        ("judge_pass_score:", "judge_pas_score:", "missing judge_pass_score"),
    ],
)
def test_a_mistake_in_the_evaluator_file_stops_the_start(settings, tmp_path: Path, old, new, message):
    text = settings.paths.evaluators.read_text()
    assert old in text
    path = tmp_path / "evaluators.yaml"
    path.write_text(text.replace(old, new))
    with pytest.raises(ConfigError, match=message):
        EvaluatorConfig.load(path)


def test_compression_and_limits_are_settings():
    env = {"KAFKA_COMPRESSION_TYPE": "gzip", "LLMOBS_MAX_BODY_BYTES": "100", "LLMOBS_OUTBOX_RETENTION_DAYS": "0"}
    s = Settings.from_env(env)
    assert (s.kafka_compression, s.max_body_bytes, s.outbox_retention_days) == ("gzip", 100, 0)
    assert Settings.from_env({}).kafka_compression == "none"
