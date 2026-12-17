# The merchant daily statement projection: how one payment event changes a merchant's
# statement row. Shared by the Kafka consumer, the in-process relay and both stores.
#
# Author: Animesh Kumar Dubey

"""A statement row per (merchant, currency, UTC day of the event) with running totals.
``net_payable`` is what the platform owes the merchant for that day's activity:
captured minus fees minus refunds."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

STATEMENT_FIELDS = ("events", "payments_captured", "captured_amount", "fees", "refunded_amount", "settled_amount")


def statement_delta(payload: dict[str, Any]) -> tuple[str, str, date, dict[str, int]]:
    occurred = datetime.fromisoformat(str(payload["occurred_at"]).replace("Z", "+00:00"))
    delta = dict.fromkeys(STATEMENT_FIELDS, 0)
    delta["events"] = 1
    event_type = payload["event_type"]
    amount = int(payload["amount"])
    if event_type == "payment.captured":
        delta["payments_captured"] = 1
        delta["captured_amount"] = amount
        delta["fees"] = int(payload.get("fee", 0))
    elif event_type in ("payment.partially_refunded", "payment.refunded"):
        delta["refunded_amount"] = amount
    elif event_type == "payment.settled":
        delta["settled_amount"] = amount
    return payload["merchant_id"], payload["currency"], occurred.date(), delta


def net_payable(row: dict[str, Any]) -> int:
    return int(row["captured_amount"]) - int(row["fees"]) - int(row["refunded_amount"])
