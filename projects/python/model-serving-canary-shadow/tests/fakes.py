# Author: Animesh Kumar Dubey

"""Deliberately bad models used to exercise the gates. Module level so they pickle."""

from __future__ import annotations

import numpy as np


class FlippedModel:
    """Wraps a fitted model and inverts its probabilities: maximal disagreement."""

    def __init__(self, inner) -> None:
        self.inner = inner
        self.classes_ = np.array([0, 1])
        self.n_features_in_ = inner.n_features_in_

    def predict_proba(self, X):
        return self.inner.predict_proba(X)[:, ::-1]


class BrokenModel:
    """Raises on every call, like a candidate with a bad artifact or feature bug."""

    classes_ = np.array([0, 1])

    def __init__(self, n_features: int) -> None:
        self.n_features_in_ = n_features

    def predict_proba(self, X):
        raise RuntimeError("candidate exploded")
