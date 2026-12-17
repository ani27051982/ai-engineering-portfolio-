# Tests for the pure formatting functions: money, badges, and the tables built from real
# API bodies.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from ledger_ui import views


def test_money():
    assert views.money(123456, "USD") == "1,234.56 USD"
    assert views.money(-5, "EUR") == "-0.05 EUR"
    assert views.money(None, "USD") == ""


def test_badges_cover_every_state():
    assert views.badge("SETTLED") == ":green-badge[SETTLED]"
    assert views.badge("FAILED") == ":red-badge[FAILED]"
    assert len(views.STATES) == 8


def test_payments_frame_and_counts(bodies):
    items = bodies["payments"]["items"]
    frame = views.payments_frame(items)
    assert list(frame["state"]) == [p["state"] for p in items]
    assert views.state_counts(items) == {"SETTLED": 1, "PARTIALLY_REFUNDED": 1, "FAILED": 1}


def test_timeline_and_postings(bodies):
    payment = bodies["payment"]
    timeline = views.timeline_frame(payment)
    assert list(timeline["to"]) == ["CREATED", "AUTHORIZED", "CAPTURED", "PARTIALLY_REFUNDED"]
    postings = views.postings_frame(list(bodies["transactions"].values()))
    assert len(postings) == 2 + 5 + 2  # authorize, capture, refund
    debits = postings[postings["debit"] != ""]
    assert "cash:clearing" in set(debits["account"])


def test_trial_balance_frames(bodies):
    frames = views.trial_balance_frames(bodies["trial_balance"])
    assert set(frames) == {"EUR", "USD"}
    total = frames["USD"].iloc[-1]
    assert total["account"] == "Total" and total["debit"] == total["credit"]


def test_account_options(bodies):
    options = views.account_options(bodies["trial_balance"])
    assert "cash:clearing (USD)" in options and "revenue:fees (EUR)" in options


def test_report_frames(bodies):
    report = bodies["report"]
    summary = views.report_summary_frame(report)
    assert set(summary["outcome"]) == set(report["summary"])
    rows = views.report_rows_frame(report, "duplicate_in_file")
    assert list(rows["outcome"]) == ["duplicate_in_file"]
    assert len(views.report_rows_frame(report, "all")) == len(report["rows"])
