# Every page run with streamlit.testing AppTest against the mocked ledger API.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import httpx
import respx
import streamlit as st
from streamlit.testing.v1 import AppTest

from .conftest import BASE, ROOT


def texts(elements) -> list[str]:
    return [e.value for e in elements]


def test_app_shell_shows_readiness(api):
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert any("Ledger API ready" in s for s in texts(at.sidebar.success))


def test_app_shell_when_the_api_is_offline():
    with respx.mock(base_url=BASE) as mock:
        mock.get(url__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert any("Ledger API offline" in e for e in texts(at.sidebar.error))


def test_payments_list_and_detail(api, bodies, page):
    at = page("pages/payments.py")
    assert not at.exception
    assert len(at.dataframe[0].value) == 3
    assert any(":green-badge[SETTLED]" in m for m in texts(at.markdown))
    # choose the partially refunded payment
    label = next(o for o in at.selectbox(key="payment_choice").options if "PARTIALLY_REFUNDED" in o)
    at.selectbox(key="payment_choice").select(label).run()
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Captured"] == "100.00 USD" and metrics["Refunded"] == "25.00 USD" and metrics["Fee"] == "3.20 USD"
    timeline, postings = at.dataframe[1].value, at.dataframe[2].value
    assert list(timeline["to"])[-1] == "PARTIALLY_REFUNDED"
    assert len(postings) == 9


def test_failed_payment_shows_the_decline(api, page):
    at = page("pages/payments.py")
    label = next(o for o in at.selectbox(key="payment_choice").options if "FAILED" in o)
    at.selectbox(key="payment_choice").select(label).run()
    assert any("card_declined" in w for w in texts(at.warning))
    assert any("No ledger postings" in i for i in texts(at.info))


def test_payments_filter_is_sent(api, page):
    at = page("pages/payments.py")
    at.selectbox(key="state_filter").select("SETTLED").run()
    assert any(c.request.url.params.get("state") == "SETTLED" for c in api.calls)


def test_payments_offline(page):
    with respx.mock(base_url=BASE) as mock:
        mock.get(url__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        at = page("pages/payments.py")
    assert any("offline" in e for e in texts(at.error))


def test_accounts_page(api, page):
    at = page("pages/accounts.py")
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Normal side"] == "DEBIT"
    assert len(at.dataframe[0].value) >= 1


def test_trial_balance_page(api, page):
    at = page("pages/trial_balance.py")
    assert not at.exception
    assert any("Balanced in every currency" in s for s in texts(at.success))
    assert [h.value for h in at.subheader] == ["EUR balanced", "USD balanced"]


def test_trial_balance_unbalanced_is_an_error(api, bodies, page):
    tb = bodies["trial_balance"]
    tb["balanced"] = False
    api.get("/v1/ledger/trial-balance").respond(json=tb)
    at = page("pages/trial_balance.py")
    assert any("NOT balanced" in e for e in texts(at.error))


def test_reconcile_pasted_csv(api, bodies, page):
    at = page("pages/reconciliation.py")
    at.text_area(key="pasted").input(bodies["csv"])
    at.button(key="run").click().run()
    assert not at.exception
    assert any("Reconciled 3 file rows" in s for s in texts(at.success))
    assert api.calls.last.request.content == bodies["csv"].encode()
    summary = at.dataframe[0].value
    assert dict(zip(summary["outcome"], summary["rows"], strict=True))["duplicate_in_file"] == 1
    at.selectbox(key="outcome_filter").select("missing_in_ledger").run()
    assert list(at.dataframe[1].value["outcome"]) == ["missing_in_ledger"]


def test_reconcile_without_input_warns(api, page):
    at = page("pages/reconciliation.py")
    at.button(key="run").click().run()
    assert any("Choose a file" in w for w in texts(at.warning))


def test_reconcile_rejected_file_shows_the_line(api, page):
    api.post("/v1/reconciliations").respond(
        400, json={"code": "invalid_settlement_file", "detail": "status must be SETTLED", "line": 2}
    )
    at = page("pages/reconciliation.py")
    at.text_area(key="pasted").input(
        "processor_ref,payment_id,amount,currency,status,settled_at\nx,,1,USD,NO,2026-12-16"
    )
    at.button(key="run").click().run()
    assert any("line 2" in e for e in texts(at.error))


def test_open_stored_report(api, bodies, page):
    at = page("pages/reconciliation.py")
    at.text_input(key="lookup").input(bodies["report"]["id"]).run()
    assert any("stored report" in i for i in texts(at.info))


def test_a_new_report_is_not_replaced_by_the_id_in_the_lookup_field(api, bodies, page):
    old = {**bodies["report"], "id": "old-report", "file_sha256": "0" * 64}
    api.get("/v1/reconciliations/old-report").respond(json=old)
    at = page("pages/reconciliation.py")
    at.text_input(key="lookup").input("old-report").run()
    assert any("Report old-report" in c for c in texts(at.caption))
    at.text_area(key="pasted").input(bodies["csv"])
    at.button(key="run").click().run()
    assert any("Reconciled 3 file rows" in s for s in texts(at.success)) and not at.info
    at.selectbox(key="outcome_filter").select("matched").run()  # a later rerun keeps it too
    assert any(f"Report {bodies['report']['id']}" in c for c in texts(at.caption))


def test_a_file_that_is_still_running_is_a_warning(api, bodies, page):
    api.post("/v1/reconciliations").mock(side_effect=httpx.ReadTimeout("slow"))
    at = page("pages/reconciliation.py")
    at.text_area(key="pasted").input(bodies["csv"])
    at.button(key="run").click().run()
    assert any("still working" in w for w in texts(at.warning)) and not at.error


def test_payments_say_when_the_list_is_cut(api, bodies, page):
    assert not any("latest 200" in c for c in texts(page("pages/payments.py").caption))
    many = [{**bodies["payments"]["items"][0], "customer_ref": f"c{n}"} for n in range(200)]
    api.get("/v1/payments").respond(json={"items": many, "count": 200, "limit": 200})
    st.cache_data.clear()
    assert any("latest 200" in c for c in texts(page("pages/payments.py").caption))


def test_accounts_and_trial_balance_when_the_api_is_offline(page):
    with respx.mock(base_url=BASE) as mock:
        mock.get(url__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        accounts = page("pages/accounts.py")
        trial = page("pages/trial_balance.py")
    assert any("offline" in e for e in texts(accounts.error))
    assert any("offline" in e for e in texts(trial.error))


def test_empty_ledger_has_no_accounts_and_no_postings(api, bodies, page):
    tb = bodies["trial_balance"]
    tb["currencies"] = []
    api.get("/v1/ledger/trial-balance").respond(json=tb)
    accounts = page("pages/accounts.py")
    assert "No account has postings yet." in texts(accounts.info)
    trial = page("pages/trial_balance.py")
    assert "No postings yet." in texts(trial.info)


def test_account_balance_error_is_shown(api, page):
    api.get(url__regex=r".*/v1/accounts/[^/]+/balance$").respond(
        404, json={"code": "not_found", "message": "no such account"}
    )
    at = page("pages/accounts.py")
    assert not at.exception
    assert at.error and not at.metric
