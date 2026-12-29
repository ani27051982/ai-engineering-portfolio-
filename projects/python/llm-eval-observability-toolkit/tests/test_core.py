# Unit tests of the shared helpers, the config loaders, the stand-in model and structured logging.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import io
import json
import logging
from decimal import Decimal
from pathlib import Path

import pytest

from llmobs import logging_setup
from llmobs.config import AlertConfig, ConfigError, EvaluatorConfig, PriceTable, VariantsConfig, load_dataset
from llmobs.standin import CallPlan, apply_weakness, build_prompt, simulate
from llmobs.store.migrate import MIGRATIONS_DIR, MigrationError, migration_files
from llmobs.util import DeterministicIds, duration_ms, iso, parse_iso, parse_window, percentile, round_half_up, sha_hex, unit

# ---------------------------------------------------------------- util


def test_unit_is_stable_and_in_range():
    # Pinned so the Java implementation can check the same value.
    assert unit("demo|0|app") == pytest.approx(int(sha_hex("demo|0|app")[:16], 16) / 2**64)
    values = [unit(f"k{i}") for i in range(500)]
    assert all(0 <= v < 1 for v in values)
    assert 0.4 < sum(values) / len(values) < 0.6


def test_round_half_up_differs_from_bankers_rounding():
    assert round_half_up(0.125, 2) == 0.13
    assert round(0.125, 2) == 0.12
    assert round_half_up(2.5, 0) == 3.0


def test_nearest_rank_percentile():
    values = sorted([15, 20, 35, 40, 50])
    assert percentile(values, 50) == 35
    assert percentile(values, 95) == 50
    assert percentile(values, 30) == 20
    assert percentile([], 95) is None
    assert percentile([7.0], 99) == 7.0


def test_duration_and_timestamps():
    assert duration_ms(0, 1_234_567) == 1.235
    assert iso(parse_iso("2026-12-01T13:05:00.12Z")) == "2026-12-01T13:05:00.120Z"
    assert parse_window("15m").total_seconds() == 900
    assert parse_window("0m").total_seconds() == 0
    with pytest.raises(ValueError):
        parse_window("15 minutes")


def test_deterministic_ids_follow_the_contract():
    ids = DeterministicIds("demo-day")
    assert ids.trace_id() == sha_hex("demo-day|trace|0")[:32]
    assert ids.span_id() == sha_hex("demo-day|span|0")[:16]
    assert ids.span_id() == sha_hex("demo-day|span|1")[:16]


# ---------------------------------------------------------------- config


def test_price_table_uses_decimal_and_leaves_unknown_models_null(settings):
    prices = PriceTable.load(settings.paths.prices)
    assert prices.cost("standin-pro", 1000, 500) == Decimal("0.00750000")
    assert prices.cost("standin-lite", 3, 1) == Decimal("0.00000105")
    assert prices.cost("mystery-model", 1000, 1000) is None
    assert prices.cost(None, 10, 10) is None


def test_evaluator_config_rejects_unknown_evaluators(tmp_path: Path):
    bad = tmp_path / "ev.yaml"
    bad.write_text("routes:\n  r:\n    evaluators: [vibes]\n")
    with pytest.raises(ConfigError, match="unknown evaluators"):
        EvaluatorConfig.load(bad)


def test_evaluator_config_routes(shared):
    ev = shared.evaluators
    assert ev.route("extract.invoice").sample_rate == 1.0
    assert ev.route("unknown.route").evaluators == ("pii_leak",)
    assert ev.route("unknown.route").sample_rate == 0.0
    assert "i can't" in ev.refusal_phrases


def test_alert_config_validates_rules(tmp_path: Path, shared):
    assert [r.name for r in shared.alerts.rules] == [
        "support-p95-latency",
        "invoice-error-rate",
        "docs-assistant-daily-budget",
        "judge-pass-rate-drop",
        "pii-leak",
    ]
    rule = shared.alerts.rules[0]
    assert (rule.window_s, rule.for_s, rule.threshold, rule.min_count) == (900, 600, 2500.0, 3)
    bad = tmp_path / "a.yaml"
    bad.write_text("rules:\n  - {name: x, type: latency_p95, window: 5m}\n")
    with pytest.raises(ConfigError, match="threshold_ms"):
        AlertConfig.load(bad)
    bad.write_text("rules:\n  - {name: x, type: nonsense}\n")
    with pytest.raises(ConfigError):
        AlertConfig.load(bad)


def test_dataset_has_48_items_16_per_route(items):
    assert len(items) == 48
    for route in ("support.answer", "extract.invoice", "rag.answer"):
        assert sum(1 for i in items if i.route == route) == 16


def test_dataset_rejects_duplicates(tmp_path: Path):
    line = json.dumps({"id": "a", "route": "r", "input": "i", "reference": "x", "expected": {}})
    path = tmp_path / "d.jsonl"
    path.write_text(line + "\n" + line + "\n")
    with pytest.raises(ConfigError, match="duplicate"):
        load_dataset(path)


def test_migration_files_are_numbered():
    files = migration_files(MIGRATIONS_DIR)
    assert [v for v, _, _ in files] == [1, 2, 3, 4]


def test_migration_runner_rejects_bad_names(tmp_path: Path):
    (tmp_path / "1_init.sql").write_text("select 1")
    with pytest.raises(MigrationError):
        migration_files(tmp_path)


# ---------------------------------------------------------------- stand-in


@pytest.fixture(scope="module")
def variants(settings) -> VariantsConfig:
    return VariantsConfig.load(settings.paths.variants)


def test_prompt_template_fills_documents(variants, items):
    rag = next(i for i in items if i.id == "rag-01")
    prompt = build_prompt(variants, rag)
    assert "- Kestrel Cloud supports single sign-on" in prompt
    empty = next(i for i in items if i.id == "rag-16")
    assert prompt.endswith(rag.context[-1]) and build_prompt(variants, empty).endswith("(none)")


def test_weaknesses(variants):
    assert apply_weakness(variants, '{"a": 1}', {"type": "break_json"}) == '{"a"'
    assert apply_weakness(variants, "One. Two. Three.", {"type": "terse"}) == "One."
    assert apply_weakness(variants, "No full stop", {"type": "terse"}) == "No full stop"
    assert apply_weakness(variants, "Hi.", {"type": "leak_phone"}).endswith("415-555-0134.")
    assert apply_weakness(variants, "a", {"type": "verbose", "factor": 3}) == "a a a"


def test_simulation_is_deterministic(variants, items):
    item = next(i for i in items if i.route == "extract.invoice")
    prompt = build_prompt(variants, item)
    a = simulate(variants, variants.variant("pro"), item, prompt, "offline")
    b = simulate(variants, variants.variant("pro"), item, prompt, "offline")
    assert a == b
    assert a.completion == item.reference
    assert a.input_tokens == -(-len(prompt) // 4)
    assert 900 <= a.latency_ms < 900 + 9 * a.output_tokens + 300


def test_lite_breaks_some_json_and_incidents_apply(variants, items):
    lite = variants.variant("lite")
    extracts = [i for i in items if i.route == "extract.invoice"]
    broken = [
        i for i in extracts if simulate(variants, lite, i, build_prompt(variants, i), "offline").completion != i.reference
    ]
    assert 1 <= len(broken) <= 5
    item = extracts[0]
    failed = simulate(variants, lite, item, "p", "1", CallPlan(fail_latency_ms=120))
    assert failed.error == "rate_limit" and failed.completion is None and failed.latency_ms == 120
    slow = simulate(variants, lite, item, "p", "1", CallPlan(latency_multiplier=7.0))
    fast = simulate(variants, lite, item, "p", "1")
    assert slow.latency_ms == pytest.approx(fast.latency_ms * 7)


# ---------------------------------------------------------------- logging


def test_json_logs_carry_correlation_id_and_hide_secrets():
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging_setup.JsonFormatter())
    logger = logging.getLogger("llmobs.test")
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    token = logging_setup.correlation_id.set("req-42")
    try:
        logger.info("ingested", extra={"spans": 3, "api_key": "sk-very-secret"})
    finally:
        logging_setup.correlation_id.reset(token)
        logger.removeHandler(handler)
    line = json.loads(stream.getvalue())
    assert line["msg"] == "ingested" and line["spans"] == 3
    assert line["correlation_id"] == "req-42"
    assert line["api_key"] == "[redacted]"
    assert line["ts"].endswith("Z")


def test_redis_client_takes_a_private_ca_only_for_tls():
    from llmobs.redis_support import redis_client

    pem = "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----"
    tls = redis_client("rediss://cache.example.internal:6378/0", ca_pem=pem)
    assert tls.connection_pool.connection_kwargs["ssl_ca_data"] == pem
    plain = redis_client("redis://localhost:6379/0", ca_pem=pem)
    assert "ssl_ca_data" not in plain.connection_pool.connection_kwargs
