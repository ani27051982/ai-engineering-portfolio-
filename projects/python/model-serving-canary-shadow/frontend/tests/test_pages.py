# Author: Animesh Kumar Dubey

"""Every page run with streamlit.testing.v1.AppTest against a mocked gateway (respx)."""

from __future__ import annotations

import json

import httpx
import respx
import streamlit as st

from .conftest import BASE, ROOT


def _texts(elements) -> list[str]:
    return [e.value for e in elements]


# ---- shell and overview ------------------------------------------------------------------------


def test_app_shell_shows_gateway_status(gateway):
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "Gateway up, production v1" in _texts(at.sidebar.success)
    assert at.sidebar.text_input(key="admin_token").value == ""


def test_app_shell_when_the_gateway_is_offline():
    from streamlit.testing.v1 import AppTest

    with respx.mock(base_url=BASE) as mock:
        mock.get("/health").mock(side_effect=httpx.ConnectError("refused"))
        at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert "Gateway offline" in _texts(at.sidebar.error)


def test_overview_offline_shows_an_error(page):
    with respx.mock(base_url=BASE) as mock:
        mock.get("/health").mock(side_effect=httpx.ConnectError("refused"))
        at = page("pages/overview.py")
    assert any("Gateway offline" in e for e in _texts(at.error))
    assert not at.metric


def test_overview_without_a_token_shows_state_and_asks_for_it(gateway, page):
    at = page("pages/overview.py", token=None)
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Production"] == "v1" and metrics["Candidate"] == "v2" and metrics["Mode"] == "canary"
    assert metrics["Canary target"] == "20%"
    assert any("admin token" in i for i in _texts(at.info))
    assert not any(call.request.url.path == "/admin/compare" for call in gateway.calls)


def test_overview_with_data(gateway, page):
    at = page("pages/overview.py")
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Paired samples"] == "300" and metrics["Agreement"] == "98.0%"
    assert any("All gates pass" in s for s in _texts(at.success))
    table = at.dataframe[0].value.set_index("version")
    assert table.loc["v2", "served"] == 53


def test_overview_blocked_gates_and_no_traffic(gateway, bodies, page):
    report = bodies["compare"]
    report["promotion_gates"] = {
        "passed": False,
        "checks": [{"gate": "min_samples", "passed": False, "value": 0, "threshold": 100}],
    }
    for stats in report["versions"].values():
        stats["served"] = 0
    gateway.get("/admin/compare").respond(json=report)
    at = page("pages/overview.py")
    assert any("Minimum paired samples" in e for e in _texts(at.error))
    assert any("No requests in this comparison window" in i for i in _texts(at.info))


def test_overview_without_a_production_model(gateway, page):
    gateway.get("/health").respond(
        503,
        json={
            "status": "no_model",
            "production_version": None,
            "candidate_version": None,
            "mode": "off",
            "canary_percent": 0,
        },
    )
    at = page("pages/overview.py", token=None)
    assert any("no production model" in w for w in _texts(at.warning))


def test_overview_with_a_rejected_token(gateway, page):
    gateway.get("/admin/compare").respond(401, json={"detail": "missing or invalid X-Admin-Token"})
    at = page("pages/overview.py", token="wrong")
    assert any("rejected the admin token" in e for e in _texts(at.error))


# ---- canary and shadow -------------------------------------------------------------------------


def test_release_page_shows_comparison_and_gates(gateway, page):
    at = page("pages/release.py")
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Agreement rate"] == "98.00%" and metrics["Candidate error rate"] == "0.00%"
    gates = at.dataframe[1].value
    assert len(gates) == 6 and set(gates["result"]) == {"pass"}
    assert at.selectbox[0].value == "v2" and at.radio[0].value == "canary" and at.slider[0].value == 20.0


def test_release_page_applies_a_router_change(gateway, page):
    route = gateway.post("/admin/router").respond(
        json={"production_version": "v1", "candidate_version": "v2", "mode": "shadow", "canary_percent": 20.0}
    )
    at = page("pages/release.py")
    at.radio[0].set_value("shadow")
    at.button[0].click().run()
    assert json.loads(route.calls.last.request.content) == {
        "clear_candidate": False,
        "candidate_version": "v2",
        "mode": "shadow",
        "canary_percent": 20.0,
    }
    assert any("Router change done" in s for s in _texts(at.success))


def test_release_page_clears_the_candidate(gateway, page):
    route = gateway.post("/admin/router").respond(
        json={"production_version": "v1", "candidate_version": None, "mode": "off", "canary_percent": 0.0}
    )
    at = page("pages/release.py")
    at.selectbox[0].select("(none)")
    at.button[0].click().run()
    assert json.loads(route.calls.last.request.content) == {"clear_candidate": True}


def test_promote_needs_the_confirmation(gateway, page):
    at = page("pages/release.py")
    promote = next(b for b in at.button if b.label == "Promote")
    assert promote.disabled


def test_promote_success(gateway, page):
    route = gateway.post("/admin/promote").respond(
        json={
            "promoted": "v2",
            "previous_production": "v1",
            "promotion_gates": {"passed": True},
            "router": {},
        }
    )
    at = page("pages/release.py")
    at.checkbox(key="confirm_promote").check().run()
    next(b for b in at.button if b.label == "Promote").click().run()
    assert route.called
    assert any("v2 is production (was v1)" in s for s in _texts(at.success))
    assert at.checkbox(key="confirm_promote").value is False  # one confirmation, one action


def test_blocked_promotion_lists_the_failing_gates(gateway, page):
    gateway.post("/admin/promote").respond(
        409,
        json={
            "detail": {
                "message": "promotion blocked by gates",
                "promotion_gates": {
                    "passed": False,
                    "checks": [
                        {"gate": "min_samples", "passed": False},
                        {"gate": "min_agreement", "passed": False},
                    ],
                },
            }
        },
    )
    at = page("pages/release.py")
    at.checkbox(key="confirm_promote").check().run()
    next(b for b in at.button if b.label == "Promote").click().run()
    error = " ".join(_texts(at.error))
    assert "Promote failed" in error and "Minimum paired samples, Minimum agreement rate" in error


def test_rollback_is_disabled_without_history(gateway, page):
    at = page("pages/release.py")
    assert next(b for b in at.button if b.label == "Roll back").disabled


def test_rollback(gateway, bodies, page):
    bodies["models"]["production_history"] = ["v1"]
    bodies["models"]["production_version"] = "v2"
    gateway.get("/admin/models").respond(json=bodies["models"])
    route = gateway.post("/admin/rollback").respond(
        json={"rolled_back_from": "v2", "production_version": "v1", "router": {}}
    )
    at = page("pages/release.py")
    at.checkbox(key="confirm_rollback").check().run()
    next(b for b in at.button if b.label == "Roll back").click().run()
    assert route.called
    assert any("back on v1" in s for s in _texts(at.success))


def test_rollback_sends_what_the_page_showed(gateway, bodies, page):
    """Somebody else rolls back between the last look and the click."""
    bodies["models"]["production_history"] = ["v1", "v2"]
    bodies["router"]["production_version"] = "v3"
    gateway.get("/admin/models").respond(json=bodies["models"])
    gateway.get("/admin/router").respond(json=bodies["router"])
    route = gateway.post("/admin/rollback").respond(409, json={"detail": "production is v2, not v3"})
    at = page("pages/release.py")
    at.checkbox(key="confirm_rollback").check().run()
    gateway.get("/admin/router").respond(json=bodies["router"] | {"production_version": "v2"})
    st.cache_data.clear()  # the 5 seconds of the cache are over
    next(b for b in at.button if b.label == "Roll back").click().run()
    assert json.loads(route.calls.last.request.content) == {"expected_production": "v3"}
    assert any("production is v2, not v3" in s for s in _texts(at.error))


def test_reset_window(gateway, page):
    route = gateway.post("/admin/compare/reset").respond(json={"cleared": True, "window_id": "abc"})
    at = page("pages/release.py")
    next(b for b in at.button if b.label == "Reset window").click().run()
    assert route.called and any("abc" in s for s in _texts(at.success))


def test_release_page_needs_a_token(gateway, page):
    at = page("pages/release.py", token=None)
    assert any("admin token" in i for i in _texts(at.info))
    assert not at.button


# ---- models ------------------------------------------------------------------------------------


def test_models_page(gateway, page):
    at = page("pages/models.py")
    assert not at.exception
    table = at.dataframe[0].value.set_index("version")
    assert table.loc["v1", "stage"] == "production" and table.loc["v2", "stage"] == "candidate (canary)"
    audit = at.dataframe[1].value
    assert audit.iloc[0]["action"] == "promote" and audit.iloc[0]["actor"] == "scripts.train"


def test_models_page_without_audit_and_empty_registry(gateway, bodies, page):
    bodies["models"].pop("release_audit")
    gateway.get("/admin/models").respond(json=bodies["models"])
    at = page("pages/models.py")
    assert any("Postgres registry" in c for c in _texts(at.caption))
    st.cache_data.clear()  # reads are cached for a few seconds, as in the app
    gateway.get("/admin/models").respond(
        json={"production_version": None, "production_history": [], "versions": []}
    )
    at = page("pages/models.py")
    assert any("registry is empty" in i for i in _texts(at.info))


# ---- playground --------------------------------------------------------------------------------


def test_playground_predicts_the_sample_row(gateway, page):
    route = gateway.post("/predict").respond(
        json={
            "prediction": 1,
            "probability": 0.99,
            "model_version": "v2",
            "route": "canary",
            "request_id": "playground-1",
        }
    )
    at = page("pages/playground.py", token=None)
    at.button[0].click().run()  # load the sample row
    assert len(json.loads(at.text_area(key="features_text").value)) == 30
    next(b for b in at.button if b.label == "Predict").click().run()
    sent = json.loads(route.calls.last.request.content)
    assert len(sent["features"]) == 30
    assert sent["request_id"] == "playground-1"
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Answered by"] == "v2" and metrics["P(class 1)"] == "0.9900"


def test_playground_rejects_bad_input_without_calling(gateway, page):
    route = gateway.post("/predict").respond(json={})
    at = page("pages/playground.py", token=None)
    at.text_area(key="features_text").input("1, two")
    next(b for b in at.button if b.label == "Predict").click().run()
    assert any("must be a number" in e for e in _texts(at.error))
    assert not route.called


def test_playground_shows_gateway_validation_errors(gateway, page):
    gateway.post("/predict").respond(422, json={"detail": "expected 30 features, got 2"})
    at = page("pages/playground.py", token=None)
    at.text_area(key="features_text").input("1, 2")
    next(b for b in at.button if b.label == "Predict").click().run()
    assert any("expected 30 features" in e for e in _texts(at.error))


def test_playground_routes_several_ids(gateway, page):
    def answer(request: httpx.Request) -> httpx.Response:
        rid = json.loads(request.content)["request_id"]
        version = "v2" if rid in ("alice", "erin") else "v1"
        return httpx.Response(
            200,
            json={
                "prediction": 1,
                "probability": 0.9,
                "model_version": version,
                "route": "canary" if version == "v2" else "production",
                "request_id": rid,
            },
        )

    gateway.post("/predict").mock(side_effect=answer)
    at = page("pages/playground.py", token=None)
    at.text_area(key="features_text").input("[1, 2]")
    next(b for b in at.button if b.label == "Route these ids").click().run()
    table = at.dataframe[0].value.set_index("request id")
    assert list(table.index) == ["alice", "bob", "carol", "dave", "erin"]
    assert table.loc["alice", "version"] == "v2" and table.loc["bob", "route"] == "production"
