# Author: Animesh Kumar Dubey

"""The table and label builders on gateway response shapes."""

from __future__ import annotations

import pytest

from release_ui import views


def test_version_stages_marks_production_candidate_and_history(bodies):
    models = bodies["models"]
    models["versions"].append({"version": "v3", "created_at": "x", "metrics": {}, "description": "next"})
    models["production_history"] = ["v3"]
    df = views.version_stages(models, bodies["router"])
    assert list(df["version"]) == ["v3", "v2", "v1"]  # newest first
    stages = dict(zip(df["version"], df["stage"], strict=True))
    assert stages == {"v1": "production", "v2": "candidate (canary)", "v3": "previous production"}


def test_idle_candidate_and_registered_versions(bodies):
    router = {**bodies["router"], "mode": "off"}
    assert views.version_stages(bodies["models"], router)["stage"].tolist() == [
        "candidate (idle)",
        "production",
    ]
    router = {**router, "candidate_version": None}
    assert views.version_stages(bodies["models"], router)["stage"].tolist() == ["registered", "production"]


def test_version_stages_of_an_empty_registry():
    assert views.version_stages({"versions": []}, None).empty


def test_comparison_table_has_roles_and_latency(bodies):
    df = views.comparison_table(bodies["compare"]).set_index("version")
    assert df.loc["v1", "role"] == "production" and df.loc["v2", "role"] == "candidate"
    assert df.loc["v2", "served"] == 53 and df.loc["v2", "latency_p95_ms"] == 0.4


def test_traffic_split_shares_sum_to_one(bodies):
    df = views.traffic_split(bodies["compare"]).set_index("version")
    assert df.loc["v2", "share"] == pytest.approx(53 / 300)
    assert df["share"].sum() == pytest.approx(1.0)


def test_traffic_split_without_traffic(bodies):
    report = bodies["compare"]
    for stats in report["versions"].values():
        stats["served"] = 0
    assert views.traffic_split(report)["share"].tolist() == [0.0, 0.0]
    assert views.traffic_split({"versions": {}}).empty


def test_latency_long_skips_missing_percentiles(bodies):
    report = bodies["compare"]
    report["versions"]["v2"]["latency_ms"] = {"p50": None, "p95": None}
    df = views.latency_long(report)
    assert set(df["version"]) == {"v1 (production)"}
    assert sorted(df["percentile"]) == ["p50", "p95"]


def test_gate_table_and_failing_gates():
    gates = {
        "passed": False,
        "checks": [
            {"gate": "min_samples", "passed": False, "value": 12, "threshold": 100},
            {"gate": "min_agreement", "passed": False, "value": None, "threshold": 0.9},
            {
                "gate": "max_offline_auc_drop",
                "passed": True,
                "value": None,
                "threshold": 0.01,
                "skipped": True,
            },
        ],
    }
    df = views.gate_table(gates)
    assert df["result"].tolist() == ["fail", "fail", "skipped"]
    assert df["value"].tolist() == ["12", "n/a", "n/a"]
    assert views.failing_gates(gates) == ["Minimum paired samples", "Minimum agreement rate"]
    assert views.gate_table(None).empty


def test_gate_values_show_why_a_close_one_failed():
    check = {"gate": "max_error_rate", "passed": False, "value": 0.010033, "threshold": 0.01}
    row = views.gate_table({"checks": [check]}).iloc[0]
    assert (row["value"], row["threshold"]) == ("0.010033", "0.01")


def test_audit_table_summarises_the_evidence():
    models = {
        "release_audit": [
            {
                "action": "promote",
                "from_version": "v1",
                "to_version": "v2",
                "actor": "gw-a",
                "details": {"window_id": "w", "agreement_rate": 0.98},
                "at": "t",
            }
        ]
    }
    row = views.audit_table(models).iloc[0]
    assert row["evidence"] == "agreement_rate 0.98"
    assert views.audit_table({}).empty


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("[1, 2.5, -3]", [1.0, 2.5, -3.0]),
        ('{"features": [4, 5]}', [4.0, 5.0]),
        ("1, 2, 3", [1.0, 2.0, 3.0]),
        ("1 2\n3", [1.0, 2.0, 3.0]),
    ],
)
def test_parse_features(text, expected):
    assert views.parse_features(text) == expected


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("", "at least one"),
        ("[]", "at least one"),
        ("[1, ", "not valid JSON"),
        ('{"rows": 1}', "expected a list"),
        ("1, two", "must be a number"),
        ("[1, NaN]", "finite"),
    ],
)
def test_parse_features_errors(text, message):
    with pytest.raises(ValueError, match=message):
        views.parse_features(text)


def test_request_ids_dedupes_and_limits():
    assert views.request_ids("a\nb, a\n\n c") == ["a", "b", "c"]
    assert len(views.request_ids("\n".join(str(i) for i in range(100)), limit=5)) == 5


def test_formatters():
    assert views.percent(0.98) == "98.0%" and views.percent(None) == "n/a"
    assert views.number(0.12345, 2) == "0.12" and views.number(7) == "7" and views.number(None) == "n/a"
