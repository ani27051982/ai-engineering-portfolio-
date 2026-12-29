# Every page run with streamlit.testing AppTest against the mocked ledger API.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import httpx
import pytest
import respx
import streamlit as st
from streamlit.testing.v1 import AppTest

from ledger_ui import state
from ledger_ui.client import ApiError

from .conftest import BASE, ROOT


def texts(elements) -> list[str]:
    return [e.value for e in elements]


def test_app_shell_shows_readiness(api):
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert any("Ledger API ready" in s for s in texts(at.sidebar.success))


def test_no_page_can_be_opened_past_the_gate():
    # Streamlit serves a folder named pages/ by itself, before app.py and its gate have run.
    assert not (ROOT / "pages").exists()


def test_app_shell_when_the_api_is_offline():
    with respx.mock(base_url=BASE) as mock:
        mock.get(url__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert any("Ledger API offline" in e for e in texts(at.sidebar.error))


def test_payments_list_and_detail(api, bodies, page):
    at = page("screens/payments.py")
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
    at = page("screens/payments.py")
    label = next(o for o in at.selectbox(key="payment_choice").options if "FAILED" in o)
    at.selectbox(key="payment_choice").select(label).run()
    assert any("card_declined" in w for w in texts(at.warning))
    assert any("No ledger postings" in i for i in texts(at.info))


def test_payments_filter_is_sent(api, page):
    at = page("screens/payments.py")
    at.selectbox(key="state_filter").select("SETTLED").run()
    assert any(c.request.url.params.get("state") == "SETTLED" for c in api.calls)


def test_payments_offline(page):
    with respx.mock(base_url=BASE) as mock:
        mock.get(url__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        at = page("screens/payments.py")
    assert any("offline" in e for e in texts(at.error))


def test_accounts_page(api, page):
    at = page("screens/accounts.py")
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Normal side"] == "DEBIT"
    assert len(at.dataframe[0].value) >= 1


def test_trial_balance_page(api, page):
    at = page("screens/trial_balance.py")
    assert not at.exception
    assert any("Balanced in every currency" in s for s in texts(at.success))
    assert [h.value for h in at.subheader] == ["EUR balanced", "USD balanced"]


def test_trial_balance_unbalanced_is_an_error(api, bodies, page):
    tb = bodies["trial_balance"]
    tb["balanced"] = False
    api.get("/v1/ledger/trial-balance").respond(json=tb)
    at = page("screens/trial_balance.py")
    assert any("NOT balanced" in e for e in texts(at.error))


def test_reconcile_pasted_csv(api, bodies, page):
    at = page("screens/reconciliation.py")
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
    at = page("screens/reconciliation.py")
    at.button(key="run").click().run()
    assert any("Choose a file" in w for w in texts(at.warning))


def test_reconcile_rejected_file_shows_the_line(api, page):
    api.post("/v1/reconciliations").respond(
        400, json={"code": "invalid_settlement_file", "detail": "status must be SETTLED", "line": 2}
    )
    at = page("screens/reconciliation.py")
    at.text_area(key="pasted").input(
        "processor_ref,payment_id,amount,currency,status,settled_at\nx,,1,USD,NO,2026-12-16"
    )
    at.button(key="run").click().run()
    assert any("line 2" in e for e in texts(at.error))


def test_open_stored_report(api, bodies, page):
    at = page("screens/reconciliation.py")
    at.text_input(key="lookup").input(bodies["report"]["id"]).run()
    assert any("stored report" in i for i in texts(at.info))


def test_a_new_report_is_not_replaced_by_the_id_in_the_lookup_field(api, bodies, page):
    old = {**bodies["report"], "id": "old-report", "file_sha256": "0" * 64}
    api.get("/v1/reconciliations/old-report").respond(json=old)
    at = page("screens/reconciliation.py")
    at.text_input(key="lookup").input("old-report").run()
    assert any("Report old-report" in c for c in texts(at.caption))
    at.text_area(key="pasted").input(bodies["csv"])
    at.button(key="run").click().run()
    assert any("Reconciled 3 file rows" in s for s in texts(at.success)) and not at.info
    at.selectbox(key="outcome_filter").select("matched").run()  # a later rerun keeps it too
    assert any(f"Report {bodies['report']['id']}" in c for c in texts(at.caption))


def test_a_file_that_is_still_running_is_a_warning(api, bodies, page):
    api.post("/v1/reconciliations").mock(side_effect=httpx.ReadTimeout("slow"))
    at = page("screens/reconciliation.py")
    at.text_area(key="pasted").input(bodies["csv"])
    at.button(key="run").click().run()
    assert any("still working" in w for w in texts(at.warning)) and not at.error


def test_payments_say_when_the_list_is_cut(api, bodies, page):
    assert not any("latest 200" in c for c in texts(page("screens/payments.py").caption))
    many = [{**bodies["payments"]["items"][0], "customer_ref": f"c{n}"} for n in range(200)]
    api.get("/v1/payments").respond(json={"items": many, "count": 200, "limit": 200})
    st.cache_data.clear()
    assert any("latest 200" in c for c in texts(page("screens/payments.py").caption))


def test_accounts_and_trial_balance_when_the_api_is_offline(page):
    with respx.mock(base_url=BASE) as mock:
        mock.get(url__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        accounts = page("screens/accounts.py")
        trial = page("screens/trial_balance.py")
    assert any("offline" in e for e in texts(accounts.error))
    assert any("offline" in e for e in texts(trial.error))


def test_empty_ledger_has_no_accounts_and_no_postings(api, bodies, page):
    tb = bodies["trial_balance"]
    tb["currencies"] = []
    api.get("/v1/ledger/trial-balance").respond(json=tb)
    accounts = page("screens/accounts.py")
    assert "No account has postings yet." in texts(accounts.info)
    trial = page("screens/trial_balance.py")
    assert "No postings yet." in texts(trial.info)


def test_account_balance_error_is_shown(api, page):
    api.get(url__regex=r".*/v1/accounts/[^/]+/balance$").respond(
        404, json={"code": "not_found", "message": "no such account"}
    )
    at = page("screens/accounts.py")
    assert not at.exception
    assert at.error and not at.metric


# ---- sign-in -----------------------------------------------------------------------------------
def app() -> AppTest:
    return AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()


def signed_in(api, name="Fiona Finance", roles=("finance",)) -> None:
    me = {"sign_in": True, "name": "fiona", "full_name": name, "roles": list(roles), "merchant_id": None}
    api.get("/v1/me").respond(json=me)


SIGNED_OUT = {"status": 401, "code": "unauthenticated", "detail": "sign in first"}


def test_without_sign_in_the_page_says_so(api):
    at = app()
    assert any("Sign-in is off" in s for s in texts(at.sidebar.info))
    assert not any("sign-out" in m for m in texts(at.sidebar.markdown))


def test_shows_who_is_signed_in(api):
    signed_in(api, roles=("finance", "payments-operator"))
    at = app()
    assert "**Fiona Finance**" in texts(at.sidebar.markdown)
    assert "finance, payments-operator" in texts(at.sidebar.caption)
    assert '<a href="/auth/sign-out" target="_self">Sign out</a>' in texts(at.sidebar.markdown)
    assert len(at.dataframe) > 0


def test_nobody_signed_in_sees_only_the_way_to_sign_in(api):
    api.get("/v1/me").respond(401, json=SIGNED_OUT)
    at = app()
    assert texts(at.markdown) == ['<a href="/auth/sign-in?returnTo=%2F" target="_self">Sign in</a>']
    assert len(at.dataframe) == 0 and len(at.title) == 0


def test_an_account_without_a_role_gets_no_further(api):
    signed_in(api, "Nora Newcomer", roles=())
    at = app()
    assert texts(at.title) == ["Welcome, Nora Newcomer"] and len(at.dataframe) == 0
    assert "no role yet" in texts(at.sidebar.caption)


def test_a_sign_in_that_ends_on_a_page_leads_back_to_it(api, page):
    api.get("/v1/payments").respond(401, json=SIGNED_OUT)
    at = page("screens/payments.py")
    assert any("sign-in has ended" in w for w in texts(at.warning))
    assert any("/auth/sign-in?returnTo=" in m for m in texts(at.markdown))


def test_only_finance_may_upload(api, bodies, page):
    signed_in(api, roles=("auditor",))
    at = page("screens/reconciliation.py")
    assert len(at.button) == 0 and any("needs the role finance" in i for i in texts(at.info))
    api.get(f"/v1/reconciliations/{bodies['report']['id']}").respond(json={**bodies["report"], "by": "fiona"})
    at.text_input(key="lookup").set_value(bodies["report"]["id"]).run()
    assert any("uploaded by fiona" in c for c in texts(at.caption))


def test_the_reconciliation_page_needs_the_api(page):
    with respx.mock(base_url=BASE) as mock:
        mock.get(url__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        assert any("Ledger API offline" in e for e in texts(page("screens/reconciliation.py").error))


def test_nobody_is_shown_what_was_read_for_somebody_else(api, bodies, monkeypatch):
    held = {}
    monkeypatch.setattr(state, "cookies", lambda: held)

    def answer(request):
        theirs = "session=ava" in request.headers.get("Cookie", "")
        return httpx.Response(200, json=bodies["payments"]) if theirs else httpx.Response(401, json=SIGNED_OUT)

    route = api.get("/v1/payments").mock(side_effect=answer)
    held.update({"session": "ava", "XSRF-TOKEN": "t", "theme": "dark"})
    assert state.read("payments") == bodies["payments"]
    assert state.read("payments") == bodies["payments"] and route.call_count == 1  # from the cache
    assert route.calls.last.request.headers["Cookie"] == "session=ava; XSRF-TOKEN=t"  # and nothing else
    held["session"] = "eve"
    with pytest.raises(ApiError) as exc:
        state.read("payments")
    assert exc.value.signed_out and route.call_count == 2
