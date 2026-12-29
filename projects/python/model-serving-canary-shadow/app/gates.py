# Author: Animesh Kumar Dubey

"""Promotion gates evaluated against the comparison report."""

from __future__ import annotations

from typing import Any

from .config import GateConfig


def _shown(value: float | None) -> float | None:
    """For people. The gates compare the exact value."""
    return None if value is None else round(value, 6)


def evaluate_gates(report: dict[str, Any], gates: GateConfig) -> dict[str, Any]:
    candidate = report.get("candidate_version")
    checks: list[dict[str, Any]] = []

    def check(name: str, passed: bool, value: Any, threshold: Any) -> None:
        checks.append({"gate": name, "passed": bool(passed), "value": value, "threshold": threshold})

    check("candidate_configured", candidate is not None, candidate, "set")

    paired = report.get("paired_samples", 0)
    check("min_samples", paired >= gates.min_samples, paired, gates.min_samples)

    agreement = report.get("agreement_rate")
    check(
        "min_agreement",
        agreement is not None and agreement >= gates.min_agreement,
        _shown(agreement),
        gates.min_agreement,
    )

    cand_stats = report.get("versions", {}).get(candidate, {}) if candidate else {}
    error_rate = cand_stats.get("error_rate") if cand_stats.get("requests") else None
    check(
        "max_error_rate",
        error_rate is not None and error_rate <= gates.max_error_rate,
        _shown(error_rate),
        gates.max_error_rate,
    )

    delta = report.get("mean_probability_delta")
    check(
        "max_mean_probability_delta",
        # nine digits: more is noise of the floating point sum, not a difference
        delta is not None and round(delta, 9) <= gates.max_mean_probability_delta,
        _shown(delta),
        gates.max_mean_probability_delta,
    )

    # Offline check from the registry: the candidate's held out ROC AUC may not fall more
    # than the allowed margin below production's. Skipped when either version lacks it.
    offline = report.get("offline_metrics", {})
    prod_auc = offline.get("production", {}).get("roc_auc")
    cand_auc = offline.get("candidate", {}).get("roc_auc")
    if prod_auc is None or cand_auc is None:
        check("max_offline_auc_drop", True, None, gates.max_offline_auc_drop)
        checks[-1]["skipped"] = True
    else:
        drop = round(prod_auc - cand_auc, 9)
        check("max_offline_auc_drop", drop <= gates.max_offline_auc_drop, _shown(drop),
              gates.max_offline_auc_drop)

    return {"passed": all(c["passed"] for c in checks), "checks": checks}
