# Author: Animesh Kumar Dubey

"""Export a fitted scaler plus logistic regression as a small, portable JSON file.

The Java service computes score = sigmoid(intercept + sum(coef_i * (x_i - mean_i) / std_i)),
so the file carries everything needed for that and nothing framework specific.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Sequence

import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

SCHEMA_VERSION = 1
REQUIRED_KEYS = {
    "schema_version",
    "model_version",
    "model_type",
    "feature_names",
    "means",
    "stds",
    "coefficients",
    "intercept",
    "threshold",
    "parity_samples",
}


def build_export(
    feature_names: Sequence[str],
    scaler: StandardScaler,
    model: LogisticRegression,
    threshold: float,
    model_version: str,
    parity_rows: np.ndarray,
) -> dict:
    """Build the exported dict. parity_rows are raw (unscaled) feature rows used for train/serve parity tests."""
    stds = np.where(scaler.scale_ == 0, 1.0, scaler.scale_)
    probabilities = model.predict_proba(scaler.transform(parity_rows))[:, 1]
    samples = [
        {
            "features": {name: float(value) for name, value in zip(feature_names, row)},
            "expected_score": float(prob),
        }
        for row, prob in zip(parity_rows, probabilities)
    ]
    return {
        "schema_version": SCHEMA_VERSION,
        "model_version": model_version,
        "model_type": "logistic_regression",
        "feature_names": list(feature_names),
        "means": [float(v) for v in scaler.mean_],
        "stds": [float(v) for v in stds],
        "coefficients": [float(v) for v in model.coef_[0]],
        "intercept": float(model.intercept_[0]),
        "threshold": float(threshold),
        "parity_samples": samples,
    }


def write_export(export: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(export, indent=2) + "\n", encoding="utf-8")


def validate_export(export: dict) -> None:
    """Raise ValueError if the exported dict is not something the service can load."""
    missing = REQUIRED_KEYS - export.keys()
    if missing:
        raise ValueError(f"missing keys: {sorted(missing)}")
    n = len(export["feature_names"])
    if n == 0:
        raise ValueError("no features")
    for key in ("means", "stds", "coefficients"):
        if len(export[key]) != n:
            raise ValueError(f"{key} has {len(export[key])} entries, expected {n}")
    if any(s <= 0 for s in export["stds"]):
        raise ValueError("stds must be positive")
    if not 0.0 < export["threshold"] < 1.0:
        raise ValueError("threshold must be in (0, 1)")
    if export["model_type"] != "logistic_regression":
        raise ValueError("only logistic_regression is supported")
