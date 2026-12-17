# Tests for the model export: required keys, parity samples, metrics file,
# validation and the data generator.
#
# Author: Animesh Kumar Dubey

import json
import math
import sys
from pathlib import Path

import pytest

TRAINING_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(TRAINING_DIR))

from fraud_training.data import generate_transactions  # noqa: E402
from fraud_training.export import REQUIRED_KEYS, validate_export  # noqa: E402
from fraud_training.features import FEATURE_NAMES  # noqa: E402
import train  # noqa: E402


@pytest.fixture(scope="module")
def trained(tmp_path_factory):
    out = tmp_path_factory.mktemp("export")
    model_path = out / "fraud_model.json"
    metrics_path = out / "metrics.json"
    metrics = train.run(rows=8_000, seed=11, model_out=model_path, metrics_out=metrics_path, model_version="test-1")
    return json.loads(model_path.read_text()), metrics, json.loads(metrics_path.read_text())


def logistic(export, features):
    z = export["intercept"]
    for name, mean, std, coef in zip(export["feature_names"], export["means"], export["stds"], export["coefficients"]):
        z += coef * (features[name] - mean) / std
    return 1.0 / (1.0 + math.exp(-z))


def test_export_has_required_keys_and_consistent_lengths(trained):
    export, _, _ = trained
    assert REQUIRED_KEYS <= export.keys()
    assert export["feature_names"] == FEATURE_NAMES
    n = len(FEATURE_NAMES)
    assert len(export["means"]) == len(export["stds"]) == len(export["coefficients"]) == n
    assert all(s > 0 for s in export["stds"])
    assert 0 < export["threshold"] < 1
    assert export["model_version"] == "test-1"
    validate_export(export)


def test_parity_samples_match_plain_logistic_formula(trained):
    export, _, _ = trained
    assert len(export["parity_samples"]) > 0
    for sample in export["parity_samples"]:
        assert set(sample["features"]) == set(FEATURE_NAMES)
        assert logistic(export, sample["features"]) == pytest.approx(sample["expected_score"], abs=1e-9)


def test_metrics_file_written(trained):
    _, returned, on_disk = trained
    assert returned == on_disk
    lr = on_disk["logistic_regression"]
    for key in ("precision", "recall", "roc_auc", "pr_auc", "threshold"):
        assert 0.0 <= lr[key] <= 1.0
    assert lr["exported"] is True
    assert on_disk["gradient_boosting"]["exported"] is False


def test_validate_export_rejects_bad_files(trained):
    export, _, _ = trained
    broken = dict(export, coefficients=export["coefficients"][:-1])
    with pytest.raises(ValueError):
        validate_export(broken)
    with pytest.raises(ValueError):
        validate_export(dict(export, threshold=1.5))
    with pytest.raises(ValueError):
        validate_export({k: v for k, v in export.items() if k != "intercept"})


def test_generator_is_seeded_and_imbalanced():
    a = generate_transactions(2_000, seed=5)
    b = generate_transactions(2_000, seed=5)
    assert a.equals(b)
    assert 0.005 < a["is_fraud"].mean() < 0.2


def test_committed_model_file_is_valid():
    path = TRAINING_DIR.parent / "model" / "fraud_model.json"
    if not path.exists():
        pytest.skip("model not trained yet; run python3 training/train.py")
    validate_export(json.loads(path.read_text()))
