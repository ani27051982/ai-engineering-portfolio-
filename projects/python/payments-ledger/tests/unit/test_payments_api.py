# Unit tests for the payment endpoints over the in-memory store: authorize, capture, void,
# refunds, declines, the ledger postings each transition writes, listing, and validation.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest


def tx(api, tx_id):
    r = api.get(f"/v1/ledger/transactions/{tx_id}")
    assert r.status_code == 200
    return r.json()


def lines(transaction):
    return sorted((p["account_code"], p["direction"], p["amount"]) for p in transaction["postings"])


def test_create_payment_authorizes_and_holds(api, merchant):
    p = api.payment(10_000, "USD")
    assert p["state"] == "AUTHORIZED"
    assert p["authorized_amount"] == 10_000
    assert p["processor_ref"].startswith("psp_") and len(p["processor_ref"]) == 20
    assert [h["to_state"] for h in p["history"]] == ["CREATED", "AUTHORIZED"]
    assert p["allowed_actions"] == ["capture", "void"]
    auth = tx(api, p["ledger_transaction_ids"][0])
    assert auth["type"] == "AUTHORIZE"
    assert lines(auth) == [("auth:holds", "CREDIT", 10_000), ("auth:receivable", "DEBIT", 10_000)]
    assert auth["totals"] == {"USD": {"debits": 10_000, "credits": 10_000}}


def test_capture_releases_hold_and_splits_fee(api, merchant):
    p = api.payment(10_000)
    r = api.post(f"/v1/payments/{p['id']}/capture", {})
    assert r.status_code == 200
    body = r.json()
    assert body["state"] == "CAPTURED" and body["captured_amount"] == 10_000 and body["fee_amount"] == 320
    capture = tx(api, body["ledger_transaction_ids"][1])
    assert lines(capture) == [
        ("auth:holds", "DEBIT", 10_000),
        ("auth:receivable", "CREDIT", 10_000),
        ("cash:clearing", "DEBIT", 10_000),
        ("merchant:acme-books", "CREDIT", 9_680),
        ("revenue:fees", "CREDIT", 320),
    ]


def test_partial_capture_releases_the_whole_hold(api, merchant):
    p = api.payment(10_000)
    body = api.post(f"/v1/payments/{p['id']}/capture", {"amount": 4_000}).json()
    assert body["captured_amount"] == 4_000
    capture = tx(api, body["ledger_transaction_ids"][1])
    assert ("auth:holds", "DEBIT", 10_000) in lines(capture)
    assert ("cash:clearing", "DEBIT", 4_000) in lines(capture)
    assert api.runtime.service.trial_balance()["balanced"]


def test_merchant_fee_settings_are_used(api):
    api.merchant("orbit-games", fee_bps=340, fee_fixed=0)
    p = api.payment(1_250, "GBP", merchant_id="orbit-games", capture=True)
    assert p["fee_amount"] == 42  # 42.5 rounds half to even


def test_auth_and_capture_in_one_call(api, merchant):
    p = api.payment(2_000, "EUR", capture=True)
    assert p["state"] == "CAPTURED"
    assert [h["event_type"] for h in p["history"]] == ["payment.created", "payment.authorized", "payment.captured"]
    assert len(p["ledger_transaction_ids"]) == 2


def test_capture_more_than_authorized_is_422(api, merchant):
    p = api.payment(1_000)
    r = api.post(f"/v1/payments/{p['id']}/capture", {"amount": 1_001})
    assert r.status_code == 422
    assert r.json()["code"] == "invalid_amount"
    assert api.get(f"/v1/payments/{p['id']}").json()["state"] == "AUTHORIZED"


def test_second_capture_is_illegal(api, merchant):
    p = api.payment(1_000, capture=True)
    r = api.post(f"/v1/payments/{p['id']}/capture", {})
    assert r.status_code == 409
    assert r.headers["content-type"] == "application/problem+json"
    problem = r.json()
    assert problem["code"] == "illegal_transition"
    assert problem["type"] == "urn:payments-ledger:problem:illegal_transition"
    assert problem["state"] == "CAPTURED" and problem["action"] == "capture"
    assert problem["status"] == 409 and problem["instance"].endswith("/capture")


def test_void_reverses_the_hold(api, merchant):
    p = api.payment(3_000)
    body = api.post(f"/v1/payments/{p['id']}/void").json()
    assert body["state"] == "VOIDED" and body["allowed_actions"] == []
    void = tx(api, body["ledger_transaction_ids"][1])
    assert void["reverses_transaction_id"] == body["ledger_transaction_ids"][0]
    assert lines(void) == [("auth:holds", "DEBIT", 3_000), ("auth:receivable", "CREDIT", 3_000)]
    tb = api.get("/v1/ledger/trial-balance").json()
    usd = {a["code"]: a for a in tb["currencies"][0]["accounts"]}
    assert usd["auth:holds"]["credit_balance"] == 0 and usd["auth:receivable"]["debit_balance"] == 0


@pytest.mark.parametrize("action", ["void", "capture"])
def test_actions_after_void_are_409(api, merchant, action):
    p = api.payment(3_000)
    api.post(f"/v1/payments/{p['id']}/void")
    assert api.post(f"/v1/payments/{p['id']}/{action}").status_code == 409


def test_partial_then_full_refund(api, merchant):
    p = api.payment(9_000, capture=True)
    r1 = api.post(f"/v1/payments/{p['id']}/refunds", {"amount": 4_000, "reason": "one item back"})
    assert r1.status_code == 201
    assert r1.json()["state"] == "PARTIALLY_REFUNDED"
    r2 = api.post(f"/v1/payments/{p['id']}/refunds", {"amount": 5_000, "reason": "the rest"})
    body = r2.json()
    assert body["state"] == "REFUNDED" and body["refunded_amount"] == 9_000
    assert [r["amount"] for r in body["refunds"]] == [4_000, 5_000]
    refund = tx(api, body["refunds"][1]["ledger_transaction_id"])
    assert lines(refund) == [("cash:clearing", "CREDIT", 5_000), ("merchant:acme-books", "DEBIT", 5_000)]
    # fees are not returned: the merchant payable ends at minus the fee
    bal = api.get(f"/v1/accounts/{merchant['accounts']['USD']}/balance").json()
    assert bal["balance"] == -body["fee_amount"]
    assert api.post(f"/v1/payments/{p['id']}/refunds", {"amount": 1}).status_code == 409


def test_refund_more_than_captured_is_422(api, merchant):
    p = api.payment(1_000, capture=True)
    r = api.post(f"/v1/payments/{p['id']}/refunds", {"amount": 1_001})
    assert r.status_code == 422 and r.json()["refundable_amount"] == 1_000


def test_refund_before_capture_is_409(api, merchant):
    p = api.payment(1_000)
    assert api.post(f"/v1/payments/{p['id']}/refunds", {"amount": 10}).json()["code"] == "illegal_transition"


@pytest.mark.parametrize(
    ("customer", "amount", "reason"),
    [("decline-cust-9", 1_000, "card_declined"), ("cust-1", 6_000_000, "amount_over_limit")],
)
def test_declined_payment_fails_without_postings(api, merchant, customer, amount, reason):
    p = api.payment(amount, customer_ref=customer)
    assert p["state"] == "FAILED" and p["failure_reason"] == reason
    assert p["ledger_transaction_ids"] == []
    assert [h["to_state"] for h in p["history"]] == ["CREATED", "FAILED"]


def test_list_and_filter(api, merchant):
    api.merchant("nimbus-cafe")
    a = api.payment(100)
    api.payment(200, merchant_id="nimbus-cafe", capture=True)
    listed = api.get("/v1/payments", state="authorized").json()
    assert [p["id"] for p in listed["items"]] == [a["id"]]
    assert api.get("/v1/payments", merchant_id="nimbus-cafe").json()["count"] == 1
    assert api.get("/v1/payments").json()["count"] == 2
    assert api.get("/v1/payments", state="nonsense").status_code == 400


def test_accounts_api(api):
    r = api.post("/v1/accounts", {"code": "expense:chargebacks", "type": "EXPENSE", "currency": "GBP"})
    assert r.status_code == 201
    account = r.json()
    assert account["normal_side"] == "DEBIT" and account["system"] is False
    assert api.get(f"/v1/accounts/{account['id']}").json() == account
    balance = api.get(f"/v1/accounts/{account['id']}/balance").json()
    assert (balance["debits"], balance["credits"], balance["balance"]) == (0, 0, 0)
    dup = api.post("/v1/accounts", {"code": "expense:chargebacks", "type": "EXPENSE", "currency": "GBP"})
    assert dup.status_code == 409 and dup.json()["code"] == "already_exists"


@pytest.mark.parametrize(
    "body",
    [
        {"code": "cash:clearing", "type": "ASSET", "currency": "USD"},
        {"code": "merchant:x", "type": "LIABILITY", "currency": "USD"},
        {"code": "Bad Code", "type": "ASSET", "currency": "USD"},
        {"code": "asset:x", "type": "WEIRD", "currency": "USD"},
        {"code": "asset:x", "type": "ASSET", "currency": "JPY"},
        {"code": "cash:clearing\n", "type": "ASSET", "currency": "USD"},
    ],
)
def test_account_validation(api, body):
    assert api.post("/v1/accounts", body).status_code == 400


def test_postings_listing(api, merchant):
    p = api.payment(1_000, capture=True)
    cash = api.get(f"/v1/ledger/transactions/{p['ledger_transaction_ids'][1]}").json()
    cash_id = next(x["account_id"] for x in cash["postings"] if x["account_code"] == "cash:clearing")
    postings = api.get(f"/v1/accounts/{cash_id}/postings", limit=5).json()
    assert postings["postings"][0]["transaction_type"] == "CAPTURE"
    assert postings["postings"][0]["payment_id"] == p["id"]
    assert api.get(f"/v1/accounts/{cash_id}/postings", limit=0).status_code == 400


def test_merchant_create_and_duplicate(api):
    m = api.merchant("zephyr-travel", fee_bps=199, fee_fixed=500)
    assert set(m["accounts"]) == {"USD", "EUR", "INR", "GBP"}
    r = api.post("/v1/merchants", {"id": "zephyr-travel", "name": "again"})
    assert r.status_code == 409
    assert api.post("/v1/merchants", {"id": "zephyr-travel\n", "name": "look-alike"}).status_code == 400


@pytest.mark.parametrize(
    "body",
    [
        {"merchant_id": "acme-books", "amount": 10.5, "currency": "USD"},
        {"merchant_id": "acme-books", "amount": "100", "currency": "USD"},
        {"merchant_id": "acme-books", "amount": 100, "currency": "USD", "surprise": 1},
        {"merchant_id": "acme-books", "currency": "USD"},
        {"merchant_id": "acme-books", "amount": 100, "currency": "JPY"},
    ],
)
def test_payment_body_validation(api, merchant, body):
    r = api.post("/v1/payments", body)
    assert r.status_code == 400
    assert r.json()["code"] == "validation_error"


@pytest.mark.parametrize("amount", [0, -5, 10**13])
def test_payment_amount_range(api, merchant, amount):
    r = api.post("/v1/payments", {"merchant_id": "acme-books", "amount": amount, "currency": "USD"})
    assert r.status_code == 422 and r.json()["code"] == "invalid_amount"


def test_unknown_things_are_404(api, merchant):
    assert api.post("/v1/payments", {"merchant_id": "nobody", "amount": 1, "currency": "USD"}).status_code == 404
    assert api.get("/v1/payments/00000000-0000-4000-8000-000000000000").status_code == 404
    assert api.get("/v1/payments/not-a-uuid").status_code == 404
    assert api.get("/v1/accounts/nope").status_code == 404
    assert api.get("/v1/ledger/transactions/nope").status_code == 404
    assert api.get("/v1/reconciliations/nope").status_code == 404
    assert api.post("/v1/payments/00000000-0000-4000-8000-000000000000/void").status_code == 404
    r = api.get("/v1/does-not-exist")
    assert r.status_code == 404 and r.headers["content-type"] == "application/problem+json"
