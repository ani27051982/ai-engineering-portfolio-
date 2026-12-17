# Tests for the UI's HTTP client against a mocked API: paths, parameters, the derived
# Idempotency-Key for uploads, replay detection and error mapping.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import hashlib

import httpx
import pytest
import respx

from ledger_ui.client import ApiError, LedgerClient

from .conftest import BASE


def test_reads_hit_the_right_paths(api, bodies):
    with LedgerClient(BASE) as c:
        assert c.payments(state="SETTLED", merchant_id="acme-books")["count"] == 3
        assert c.payment(bodies["payment"]["id"])["id"] == bodies["payment"]["id"]
        assert c.trial_balance()["balanced"] is True
        assert c.balance("x")["code"] == "cash:clearing"
        assert c.postings("x", 10)["limit"] == 50
    call = next(x for x in api.calls if x.request.url.path == "/v1/payments")
    assert dict(call.request.url.params) == {"limit": "200", "state": "SETTLED", "merchant_id": "acme-books"}


def test_reconcile_sends_csv_with_a_hash_derived_key(api, bodies):
    data = bodies["csv"].encode()
    with LedgerClient(BASE) as c:
        report, replayed = c.reconcile(data)
    assert report["id"] == bodies["report"]["id"] and replayed is False
    request = api.calls.last.request
    assert request.headers["Content-Type"] == "text/csv"
    assert request.headers["Idempotency-Key"] == "ui-recon-" + hashlib.sha256(data).hexdigest()[:40]
    assert request.content == data


def test_reconcile_replay_is_detected(bodies):
    with respx.mock(base_url=BASE) as mock:
        mock.post("/v1/reconciliations").respond(200, json=bodies["report"])
        _, replayed = LedgerClient(BASE).reconcile(b"x")
    assert replayed is True


def test_problem_json_becomes_api_error():
    with respx.mock(base_url=BASE) as mock:
        mock.get("/v1/payments/nope").respond(404, json={"code": "not_found", "detail": "payment nope does not exist"})
        mock.post("/v1/reconciliations").respond(
            400, json={"code": "invalid_settlement_file", "detail": "amount must be an integer", "line": 3}
        )
        c = LedgerClient(BASE)
        with pytest.raises(ApiError) as exc:
            c.payment("nope")
        assert exc.value.status_code == 404 and exc.value.code == "not_found"
        with pytest.raises(ApiError) as exc:
            c.reconcile(b"bad")
        assert "(line 3)" in exc.value.message


def test_unreachable_api():
    with respx.mock(base_url=BASE) as mock:
        mock.get("/v1/ledger/trial-balance").mock(side_effect=httpx.ConnectError("refused"))
        with pytest.raises(ApiError) as exc:
            LedgerClient(BASE).trial_balance()
    assert exc.value.unreachable
