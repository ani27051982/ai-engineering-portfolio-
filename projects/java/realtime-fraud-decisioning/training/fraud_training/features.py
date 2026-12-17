# Author: Animesh Kumar Dubey

"""Feature engineering shared by training and export.

The Java service rebuilds exactly these features by name, so any change here
must be mirrored in service/src/main/java/.../model/FeatureVectorizer.java.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from .data import MERCHANT_CATEGORIES

BASE_FEATURES = [
    "log_amount",
    "is_night",
    "device_change",
    "country_mismatch",
    "txn_count_1h",
    "txn_count_24h",
    "log_amount_sum_1h",
]
CATEGORY_FEATURES = [f"mcc_{c}" for c in MERCHANT_CATEGORIES]
FEATURE_NAMES = BASE_FEATURES + CATEGORY_FEATURES


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    """Turn raw transaction columns into the model's numeric feature matrix."""
    out = pd.DataFrame(index=df.index)
    out["log_amount"] = np.log1p(df["amount"].astype(float))
    out["is_night"] = ((df["hour"] >= 0) & (df["hour"] < 6)).astype(float)
    out["device_change"] = df["device_change"].astype(float)
    out["country_mismatch"] = df["country_mismatch"].astype(float)
    out["txn_count_1h"] = df["txn_count_1h"].astype(float)
    out["txn_count_24h"] = df["txn_count_24h"].astype(float)
    out["log_amount_sum_1h"] = np.log1p(df["amount_sum_1h"].astype(float))
    for category in MERCHANT_CATEGORIES:
        out[f"mcc_{category}"] = (df["merchant_category"] == category).astype(float)
    return out[FEATURE_NAMES]
