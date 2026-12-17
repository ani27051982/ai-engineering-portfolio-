# Author: Animesh Kumar Dubey

"""Seeded synthetic transaction generator.

Every row is invented. The generator plants a few fraud patterns (night time
activity, new device, country mismatch, bursts of velocity, risky merchant
categories, large amounts) so that a simple model has something to learn.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

MERCHANT_CATEGORIES = [
    "grocery",
    "restaurant",
    "fuel",
    "travel",
    "electronics",
    "digital_goods",
    "gift_cards",
]

# Share of legitimate traffic per category, and how much each category raises fraud odds.
_CATEGORY_WEIGHTS = np.array([0.30, 0.22, 0.14, 0.10, 0.10, 0.09, 0.05])
_CATEGORY_RISK = {
    "grocery": -0.6,
    "restaurant": -0.4,
    "fuel": -0.2,
    "travel": 0.3,
    "electronics": 0.8,
    "digital_goods": 1.0,
    "gift_cards": 1.6,
}


def generate_transactions(n_rows: int = 60_000, seed: int = 42) -> pd.DataFrame:
    """Return a DataFrame of synthetic card transactions with an imbalanced fraud label.

    Columns: amount, merchant_category, hour, device_change, country_mismatch,
    txn_count_1h, txn_count_24h, amount_sum_1h, is_fraud.
    Velocity columns count the account's transactions before the current one.
    """
    rng = np.random.default_rng(seed)

    category = rng.choice(MERCHANT_CATEGORIES, size=n_rows, p=_CATEGORY_WEIGHTS)
    amount = np.round(rng.lognormal(mean=3.6, sigma=1.0, size=n_rows), 2)
    hour = rng.integers(0, 24, size=n_rows)
    device_change = rng.binomial(1, 0.06, size=n_rows)
    country_mismatch = rng.binomial(1, 0.04, size=n_rows)
    txn_count_1h = rng.poisson(0.4, size=n_rows)
    txn_count_24h = txn_count_1h + rng.poisson(2.5, size=n_rows)
    amount_sum_1h = np.round(txn_count_1h * rng.lognormal(3.4, 0.8, size=n_rows), 2)

    is_night = ((hour >= 0) & (hour < 6)).astype(int)
    category_risk = np.array([_CATEGORY_RISK[c] for c in category])

    # Latent fraud propensity: a mix of planted signals plus noise so the problem is not trivially separable.
    logit = (
        -7.4
        + 0.55 * np.log1p(amount)
        + 0.9 * is_night
        + 1.7 * device_change
        + 1.5 * country_mismatch
        + 0.55 * np.minimum(txn_count_1h, 8)
        + 0.06 * np.minimum(txn_count_24h, 30)
        + 0.15 * np.log1p(amount_sum_1h)
        + category_risk
        + rng.normal(0.0, 0.8, size=n_rows)
    )
    probability = 1.0 / (1.0 + np.exp(-logit))
    is_fraud = rng.binomial(1, probability)

    # Fraudsters tend to burst: inflate velocity on a share of fraud rows after labelling.
    burst = (is_fraud == 1) & (rng.random(n_rows) < 0.35)
    extra = rng.integers(2, 7, size=n_rows)
    txn_count_1h = np.where(burst, txn_count_1h + extra, txn_count_1h)
    txn_count_24h = np.where(burst, txn_count_24h + extra, txn_count_24h)
    amount_sum_1h = np.where(burst, amount_sum_1h + extra * amount, amount_sum_1h)

    return pd.DataFrame(
        {
            "amount": amount,
            "merchant_category": category,
            "hour": hour,
            "device_change": device_change,
            "country_mismatch": country_mismatch,
            "txn_count_1h": txn_count_1h,
            "txn_count_24h": txn_count_24h,
            "amount_sum_1h": np.round(amount_sum_1h, 2),
            "is_fraud": is_fraud,
        }
    )
