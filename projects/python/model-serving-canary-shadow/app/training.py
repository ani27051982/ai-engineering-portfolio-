# Author: Animesh Kumar Dubey

"""Training helpers shared by scripts/train.py and the retraining pipeline.

Data: scikit-learn's bundled Wisconsin breast cancer dataset (569 rows, 30 features),
so nothing is downloaded. Class 1 is "benign".
"""

from __future__ import annotations

from typing import Any

import numpy as np
from sklearn.datasets import load_breast_cancer
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from .registry import ModelRegistry, ModelVersion

SPLIT_SEED = 42
TEST_SIZE = 0.25


def load_data() -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    X, y = load_breast_cancer(return_X_y=True)
    return train_test_split(X, y, test_size=TEST_SIZE, random_state=SPLIT_SEED, stratify=y)


def build_baseline(seed: int = 42) -> tuple[Any, dict[str, Any]]:
    params = {"algorithm": "random_forest", "n_estimators": 200, "random_state": seed}
    return RandomForestClassifier(n_estimators=200, random_state=seed), params


def build_challenger() -> tuple[Any, dict[str, Any]]:
    params = {"algorithm": "logistic_regression", "max_iter": 5000, "scaled": True}
    model = Pipeline([("scale", StandardScaler()), ("clf", LogisticRegression(max_iter=5000))])
    return model, params


def evaluate(model: Any, X_test: np.ndarray, y_test: np.ndarray) -> dict[str, float]:
    pred = model.predict(X_test)
    proba = model.predict_proba(X_test)[:, 1]
    return {
        "accuracy": round(float(accuracy_score(y_test, pred)), 4),
        "roc_auc": round(float(roc_auc_score(y_test, proba)), 4),
        "f1": round(float(f1_score(y_test, pred)), 4),
        "precision": round(float(precision_score(y_test, pred)), 4),
        "recall": round(float(recall_score(y_test, pred)), 4),
        "test_rows": int(len(y_test)),
    }


def fit_and_evaluate(kind: str) -> tuple[Any, dict[str, float], dict[str, Any]]:
    """Fit ``baseline`` or ``challenger`` on the fixed train split and score the test split."""
    X_train, X_test, y_train, y_test = load_data()
    model, params = build_baseline() if kind == "baseline" else build_challenger()
    model.fit(X_train, y_train)
    return model, evaluate(model, X_test, y_test), params


def bootstrap(registry: ModelRegistry) -> list[ModelVersion]:
    """Register a baseline and a challenger; make the baseline production if none is set."""
    registered = []
    for kind, description in (
        ("baseline", "Random forest baseline"),
        ("challenger", "Scaled logistic regression challenger"),
    ):
        model, metrics, params = fit_and_evaluate(kind)
        registered.append(registry.register(model, metrics, params, description))
    if registry.get_production() is None:
        registry.set_production(registered[0].version)
    return registered


def sample_rows(n: int = 5) -> list[list[float]]:
    """Rows from the held out split, handy for demo requests."""
    _, X_test, _, _ = load_data()
    return [[round(float(v), 6) for v in row] for row in X_test[:n]]
