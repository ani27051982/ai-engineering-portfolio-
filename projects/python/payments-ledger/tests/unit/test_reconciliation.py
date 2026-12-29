# Unit tests for settlement file parsing and reconciliation: every outcome, the settlement
# postings, idempotent re-runs by file hash, multipart upload and file validation errors.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest

from ledger.errors import ProblemError
from ledger.reconciliation import OUTCOMES, parse_settlement_file

HEADER = "processor_ref,payment_id,amount,currency,status,settled_at\n"


def row(p, amount=None, currency=None, with_id=True, with_ref=True):
    return (
        f"{p['processor_ref'] if with_ref else ''},{p['id'] if with_id else ''},"
        f"{p['captured_amount'] if amount is None else amount},{currency or p['currency']},SETTLED,"
        "2026-12-16T23:00:00Z\n"
    )


def reconcile(api, text, key=None, **kwargs):
    return api.post(
        "/v1/reconciliations", content=text.encode(), key=key, headers={"Content-Type": "text/csv"}, **kwargs
    )


def test_matched_rows_settle_and_post(api, merchant):
    p = api.payment(10_000, capture=True)
    r = reconcile(api, HEADER + row(p))
    assert r.status_code == 201
    report = r.json()
    assert report["summary"]["matched"] == 1 and report["settled_amounts"] == {"USD": 10_000}
    assert report["rows"][0]["outcome"] == "matched"
    after = api.get(f"/v1/payments/{p['id']}").json()
    assert after["state"] == "SETTLED" and after["settled_amount"] == 10_000 and after["settled_at"]
    settle = api.get(f"/v1/ledger/transactions/{report['rows'][0]['ledger_transaction_id']}").json()
    assert sorted((x["account_code"], x["direction"], x["amount"]) for x in settle["postings"]) == [
        ("bank:settlement", "DEBIT", 10_000),
        ("cash:clearing", "CREDIT", 10_000),
    ]
    assert api.get(f"/v1/reconciliations/{report['id']}").json() == {**report, "by": "local"}


def test_every_outcome(api, merchant):
    ok = api.payment(1_000, capture=True)
    by_ref = api.payment(1_100, capture=True)
    wrong_amount = api.payment(2_000, capture=True)
    wrong_currency = api.payment(3_000, capture=True)
    not_in_file = api.payment(4_000, capture=True)
    authorized_only = api.payment(5_000)
    earlier = api.payment(6_000, capture=True)
    assert reconcile(api, HEADER + row(earlier)).status_code == 201
    text = (
        HEADER
        + row(ok)
        + row(by_ref, with_id=False)
        + row(wrong_amount, amount=1_999)
        + row(wrong_currency, currency="EUR")
        + row(authorized_only, amount=5_000)
        + row(ok)
        + row(earlier)
        + "psp_ghost,11111111-2222-4333-8444-555555555555,700,USD,SETTLED,2026-12-16\n"
    )
    report = reconcile(api, text).json()
    outcomes = {(r["line"], r["outcome"]) for r in report["rows"]}
    assert outcomes == {
        (2, "matched"),
        (3, "matched"),
        (4, "amount_mismatch"),
        (5, "currency_mismatch"),
        (6, "missing_in_ledger"),
        (7, "duplicate_in_file"),
        (8, "already_settled"),
        (9, "missing_in_ledger"),
        (None, "missing_in_file"),
    }
    missing = [r for r in report["rows"] if r["outcome"] == "missing_in_file"]
    # mismatched rows are in the file (with a problem), so only the absent payment is missing
    assert [r["payment_id"] for r in missing] == [not_in_file["id"]]
    assert set(report["summary"]) == set(OUTCOMES)
    assert report["summary"]["matched"] == 2 and report["row_count"] == 8
    assert api.get(f"/v1/payments/{wrong_amount['id']}").json()["state"] == "CAPTURED"
    assert api.runtime.service.trial_balance()["balanced"]
    assert api.runtime.metrics.get("ledger_reconciliation_outcomes_total", outcome="amount_mismatch") == 1


def test_refunded_before_settlement_still_settles(api, merchant):
    p = api.payment(8_000, capture=True)
    api.post(f"/v1/payments/{p['id']}/refunds", {"amount": 8_000, "reason": "cancelled"})
    report = reconcile(api, HEADER + row(p, amount=8_000)).json()
    assert report["summary"]["matched"] == 1
    after = api.get(f"/v1/payments/{p['id']}").json()
    assert after["state"] == "REFUNDED" and after["settled_amount"] == 8_000
    assert after["history"][-1]["event_type"] == "payment.settled"
    assert after["history"][-1]["from_state"] == after["history"][-1]["to_state"] == "REFUNDED"


def test_same_file_twice_changes_nothing(api, merchant):
    p = api.payment(1_000, capture=True)
    text = HEADER + row(p)
    first = reconcile(api, text)
    tx_before = api.runtime.service.trial_balance()["transaction_count"]
    second = reconcile(api, text)  # a different Idempotency-Key, same file
    assert first.status_code == 201 and second.status_code == 200
    assert second.json() == first.json()
    assert api.runtime.service.trial_balance()["transaction_count"] == tx_before
    assert api.runtime.metrics.get("ledger_reconciliations_total", run="replayed") == 1


def test_multipart_upload(api, merchant):
    p = api.payment(1_000, capture=True)
    r = api.client.post(
        "/v1/reconciliations",
        files={"file": ("day.csv", (HEADER + row(p)).encode(), "text/csv")},
        headers={"Idempotency-Key": "upload-1"},
    )
    assert r.status_code == 201 and r.json()["summary"]["matched"] == 1
    # The key's hash covers the file, not the multipart envelope: a resend with a new
    # boundary is a replay, not a 422.
    again = api.client.post(
        "/v1/reconciliations",
        files={"file": ("other-name.csv", (HEADER + row(p)).encode(), "text/csv")},
        headers={"Idempotency-Key": "upload-1"},
    )
    assert again.status_code == 201 and again.headers["Idempotent-Replayed"] == "true"


def test_wrong_media_type_is_415(api):
    r = api.post("/v1/reconciliations", {"rows": []})
    assert r.status_code == 415


@pytest.mark.parametrize(
    ("text", "fragment"),
    [
        ("", "empty"),
        ("processor_ref,payment_id,amount\n", "missing column"),
        (HEADER + "psp_1,,12.50,USD,SETTLED,2026-12-16\n", "amount"),
        (HEADER + "psp_1,,0,USD,SETTLED,2026-12-16\n", "amount"),
        (HEADER + "psp_1,,100,usd,SETTLED,2026-12-16\n", "currency"),
        (HEADER + "psp_1,,100,USD,PENDING,2026-12-16\n", "status"),
        (HEADER + "psp_1,,100,USD,SETTLED,yesterday\n", "settled_at"),
        (HEADER + ",,100,USD,SETTLED,2026-12-16\n", "payment_id or processor_ref"),
        (HEADER + "psp_1,,100,USD,SETTLED\n", "fields"),
    ],
)
def test_invalid_files_are_rejected_whole(text, fragment):
    with pytest.raises(ProblemError) as exc:
        parse_settlement_file(text.encode())
    assert exc.value.status == 400 and exc.value.code == "invalid_settlement_file"
    assert fragment in exc.value.detail


def test_invalid_file_over_http_has_line_number(api):
    r = reconcile(api, HEADER + "psp_1,,100,USD,SETTLED,2026-12-16\npsp_2,,x,USD,SETTLED,2026-12-16\n")
    assert r.status_code == 400 and r.json()["line"] == 3


def test_parser_accepts_bom_column_order_and_blank_lines():
    text = (
        "\ufeffpayment_id,processor_ref,currency,amount,status,settled_at,extra\n,psp_1,EUR,5,settled,2026-12-16,x\n\n"
    )
    rows = parse_settlement_file(text.encode())
    assert len(rows) == 1 and rows[0].amount == 5 and rows[0].currency == "EUR"


def test_a_row_that_names_two_payments_settles_neither(api, merchant):
    api.merchant("nimbus-cafe")
    a = api.payment(1_000, capture=True)
    b = api.payment(1_000, capture=True, merchant_id="nimbus-cafe")
    tail = ",1000,USD,SETTLED,2026-12-16\n"
    crossed = f"{b['processor_ref']},{a['id']}{tail}"
    unknown_ref = f"psp_ghost,{a['id']}{tail}"
    report = reconcile(api, HEADER + crossed + unknown_ref + crossed + row(b)).json()
    assert [(r["line"], r["outcome"]) for r in report["rows"][:4]] == [
        (2, "missing_in_ledger"),
        (3, "missing_in_ledger"),
        (4, "missing_in_ledger"),
        (5, "matched"),  # the bad rows do not make the good one a duplicate
    ]
    first, ghost = report["rows"][:2]
    # said of both: whether another payment has the reference (psp_ghost: none) is not
    assert first["detail"] == ghost["detail"] == "processor_ref is not the one of this payment_id"
    assert (first["payment_id"], first["processor_ref"]) == (a["id"], b["processor_ref"])  # as in the file
    assert first["ledger_amount"] is None and first["ledger_transaction_id"] is None
    assert api.get(f"/v1/payments/{a['id']}").json()["state"] == "CAPTURED"
    assert [r["payment_id"] for r in report["rows"] if r["outcome"] == "missing_in_file"] == [a["id"]]


def test_an_unknown_id_falls_back_to_the_reference(api, merchant):
    p = api.payment(1_000, capture=True)
    text = HEADER + f"{p['processor_ref']},11111111-2222-4333-8444-555555555555,1000,USD,SETTLED,2026-12-16\n"
    report = reconcile(api, text).json()
    assert report["summary"]["matched"] == 1 and report["rows"][0]["payment_id"] == p["id"]


def test_an_upper_case_payment_id_is_the_same_payment(api, merchant):
    p = api.payment(1_000, capture=True)
    assert api.get(f"/v1/payments/{p['id'].upper()}").json()["id"] == p["id"]
    report = reconcile(api, HEADER + f",{p['id'].upper()},1000,USD,SETTLED,2026-12-16\n").json()
    assert report["summary"]["matched"] == 1 and report["summary"]["missing_in_file"] == 0
    assert report["rows"][0]["payment_id"] == p["id"]


def test_the_settlement_is_booked_at_the_time_of_the_upload(api, merchant):
    p = api.payment(1_000, capture=True)
    report = reconcile(api, HEADER + f",{p['id']},1000,USD,SETTLED,2026-12-01\n").json()
    after = api.get(f"/v1/payments/{p['id']}").json()
    assert after["settled_at"] == report["created_at"] and after["settled_at"].startswith("2026-12-14")


GOOD = "psp_1,,100,USD,SETTLED,2026-12-16"


@pytest.mark.parametrize(
    ("text", "fragment", "line"),
    [
        (f'{HEADER.strip()},memo\n{GOOD},"oops\n{GOOD},b\n{GOOD},c\n', "not valid CSV", 4),
        (f'{HEADER.strip()},memo\n{GOOD},"oops\n{GOOD},b\n{GOOD},c"\n', "spans several lines", 4),
        ((HEADER + GOOD + "\n").replace("\n", "\r"), "not valid CSV", None),
        (f'{HEADER.strip()},memo\n{GOOD},"{"x" * 140_000}\n', "field larger than", None),
        (HEADER + GOOD + "\npsp_\x002,,100,USD,SETTLED,2026-12-16\n", "NUL", 3),
        (f"{HEADER.strip()},amount\n{GOOD},900\n", "repeats column(s): amount", 1),
    ],
    ids=["open-quote", "quote-over-lines", "cr-line-ends", "huge-field", "nul", "repeated-column"],
)
def test_files_that_cannot_be_read_reliably_are_refused(text, fragment, line):
    with pytest.raises(ProblemError) as exc:
        parse_settlement_file(text.encode())
    assert exc.value.status == 400 and exc.value.code == "invalid_settlement_file"
    assert fragment in exc.value.detail
    assert line is None or exc.value.extra["line"] == line
