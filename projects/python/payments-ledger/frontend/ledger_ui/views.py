# Pure functions that turn API bodies into tables, badges and labels for the pages, so the
# formatting is unit tested without running Streamlit.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from typing import Any

import pandas as pd

STATE_COLORS = {
    "CREATED": "gray",
    "AUTHORIZED": "blue",
    "CAPTURED": "violet",
    "SETTLED": "green",
    "PARTIALLY_REFUNDED": "orange",
    "REFUNDED": "orange",
    "VOIDED": "gray",
    "FAILED": "red",
}
STATES = list(STATE_COLORS)
OUTCOME_HELP = {
    "matched": "settled: the file and the ledger agree",
    "amount_mismatch": "the file amount differs from the captured amount",
    "currency_mismatch": "the file currency differs from the payment's",
    "missing_in_ledger": "no payment, or a payment that was never captured",
    "missing_in_file": "captured in the ledger, not in the file",
    "duplicate_in_file": "a second line for the same payment",
    "already_settled": "an earlier file settled it",
}


def money(amount: int | None, currency: str | None) -> str:
    """Minor units to a display string (all supported currencies have 2 decimals)."""
    if amount is None:
        return ""
    sign = "-" if amount < 0 else ""
    whole, cents = divmod(abs(int(amount)), 100)
    return f"{sign}{whole:,}.{cents:02d} {currency or ''}".strip()


def badge(state: str) -> str:
    """Streamlit markdown badge for a payment state."""
    return f":{STATE_COLORS.get(state, 'gray')}-badge[{state}]"


def payments_frame(items: list[dict[str, Any]]) -> pd.DataFrame:
    rows = [
        {
            "id": p["id"],
            "merchant": p["merchant_id"],
            "state": p["state"],
            "amount": money(p["amount"], p["currency"]),
            "captured": money(p["captured_amount"], p["currency"]) if p["captured_amount"] else "",
            "refunded": money(p["refunded_amount"], p["currency"]) if p["refunded_amount"] else "",
            "customer": p["customer_ref"],
            "created": p["created_at"],
        }
        for p in items
    ]
    return pd.DataFrame(
        rows, columns=["id", "merchant", "state", "amount", "captured", "refunded", "customer", "created"]
    )


def state_counts(items: list[dict[str, Any]]) -> dict[str, int]:
    counts = dict.fromkeys(STATES, 0)
    for p in items:
        counts[p["state"]] = counts.get(p["state"], 0) + 1
    return {k: v for k, v in counts.items() if v}


def payment_label(p: dict[str, Any]) -> str:
    return f"{p['id'][:8]}  {p['merchant_id']}  {money(p['amount'], p['currency'])}  {p['state']}"


def timeline_frame(payment: dict[str, Any]) -> pd.DataFrame:
    rows = [
        {
            "#": h["sequence"],
            "event": h["event_type"],
            "from": h["from_state"] or "",
            "to": h["to_state"],
            "amount": money(h["amount"], payment["currency"]) if h["amount"] else "",
            "by": h.get("by") or "",
            "ledger transaction": h["ledger_transaction_id"] or "",
            "at": h["occurred_at"],
        }
        for h in payment.get("history", [])
    ]
    return pd.DataFrame(rows, columns=["#", "event", "from", "to", "amount", "by", "ledger transaction", "at"])


def postings_frame(transactions: list[dict[str, Any]]) -> pd.DataFrame:
    """Every posting of the given ledger transactions, debits and credits in two columns."""
    rows = []
    for tx in transactions:
        for p in tx["postings"]:
            rows.append(
                {
                    "transaction": tx["type"],
                    "account": p.get("account_code", p["account_id"]),
                    "debit": money(p["amount"], p["currency"]) if p["direction"] == "DEBIT" else "",
                    "credit": money(p["amount"], p["currency"]) if p["direction"] == "CREDIT" else "",
                    "at": p["created_at"],
                }
            )
    return pd.DataFrame(rows, columns=["transaction", "account", "debit", "credit", "at"])


def trial_balance_frames(tb: dict[str, Any]) -> dict[str, pd.DataFrame]:
    frames = {}
    for cur in tb.get("currencies", []):
        rows = [
            {
                "account": a["code"],
                "type": a["type"],
                "debit": money(a["debit_balance"], cur["currency"]) if a["debit_balance"] else "",
                "credit": money(a["credit_balance"], cur["currency"]) if a["credit_balance"] else "",
            }
            for a in cur["accounts"]
        ]
        rows.append(
            {
                "account": "Total",
                "type": "",
                "debit": money(cur["debit_balances"], cur["currency"]),
                "credit": money(cur["credit_balances"], cur["currency"]),
            }
        )
        frames[cur["currency"]] = pd.DataFrame(rows, columns=["account", "type", "debit", "credit"])
    return frames


def account_options(tb: dict[str, Any]) -> dict[str, str]:
    """ "code (currency)" -> account id, for every account with activity."""
    out = {}
    for cur in tb.get("currencies", []):
        for a in cur["accounts"]:
            out[f"{a['code']} ({cur['currency']})"] = a["account_id"]
    return dict(sorted(out.items()))


def account_postings_frame(body: dict[str, Any]) -> pd.DataFrame:
    rows = [
        {
            "transaction": p["transaction_type"],
            "payment": (p.get("payment_id") or "")[:8],
            "debit": money(p["amount"], p["currency"]) if p["direction"] == "DEBIT" else "",
            "credit": money(p["amount"], p["currency"]) if p["direction"] == "CREDIT" else "",
            "at": p["created_at"],
        }
        for p in body.get("postings", [])
    ]
    return pd.DataFrame(rows, columns=["transaction", "payment", "debit", "credit", "at"])


def report_summary_frame(report: dict[str, Any]) -> pd.DataFrame:
    rows = [{"outcome": k, "rows": v, "meaning": OUTCOME_HELP.get(k, "")} for k, v in report["summary"].items()]
    return pd.DataFrame(rows, columns=["outcome", "rows", "meaning"])


def report_rows_frame(report: dict[str, Any], outcome: str | None = None) -> pd.DataFrame:
    rows = [
        {
            "line": r["line"] if r["line"] is not None else "",
            "outcome": r["outcome"],
            "payment": (r["payment_id"] or "")[:8],
            "processor ref": r["processor_ref"] or "",
            "file": money(r["file_amount"], r["currency"]) if r["file_amount"] is not None else "",
            "ledger": money(r["ledger_amount"], r["ledger_currency"]) if r["ledger_amount"] is not None else "",
            "detail": r["detail"],
        }
        for r in report["rows"]
        if outcome in (None, "all", r["outcome"])
    ]
    return pd.DataFrame(rows, columns=["line", "outcome", "payment", "processor ref", "file", "ledger", "detail"])
