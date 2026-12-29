# Author: Animesh Kumar Dubey

"""GatewayClient against a mocked gateway (respx): headers, bodies and error mapping."""

from __future__ import annotations

import json

import httpx
import pytest
import respx

from release_ui.client import ApiError, GatewayClient

BASE = "http://gateway.test"


@pytest.fixture
def mock():
    with respx.mock(base_url=BASE, assert_all_called=False) as m:
        yield m


def test_health_returns_the_body_for_no_model(mock):
    mock.get("/health").respond(503, json={"status": "no_model", "production_version": None})
    assert GatewayClient(BASE).health()["status"] == "no_model"


def test_admin_calls_send_the_token_header(mock):
    route = mock.get("/admin/compare").respond(json={"paired_samples": 0})
    GatewayClient(BASE, "secret").compare()
    assert route.calls.last.request.headers["X-Admin-Token"] == "secret"


def test_admin_call_without_a_token_fails_before_sending(mock):
    route = mock.get("/admin/models").respond(json={})
    with pytest.raises(ApiError) as err:
        GatewayClient(BASE).models()
    assert err.value.status_code == 401
    assert not route.called


def test_rejected_token_has_a_clear_message(mock):
    mock.get("/admin/router").respond(401, json={"detail": "missing or invalid X-Admin-Token"})
    with pytest.raises(ApiError, match="rejected the admin token"):
        GatewayClient(BASE, "wrong").router()


def test_disabled_admin_api_is_explained(mock):
    mock.get("/admin/router").respond(
        503, json={"detail": "admin API disabled: set ADMIN_TOKEN to enable it"}
    )
    with pytest.raises(ApiError, match="admin API is disabled"):
        GatewayClient(BASE, "t").router()


def test_blocked_promotion_keeps_the_gate_detail(mock):
    detail = {
        "message": "promotion blocked by gates",
        "promotion_gates": {"passed": False, "checks": [{"gate": "min_samples", "passed": False}]},
    }
    mock.post("/admin/promote").respond(409, json={"detail": detail})
    with pytest.raises(ApiError) as err:
        GatewayClient(BASE, "t").promote()
    assert err.value.status_code == 409
    assert err.value.detail == detail
    assert err.value.message == "promotion blocked by gates (409)"


def test_unreachable_gateway_is_flagged():
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    client = GatewayClient(BASE, transport=httpx.MockTransport(refuse))
    with pytest.raises(ApiError) as err:
        client.health()
    assert err.value.unreachable
    assert BASE in err.value.message


def test_timeout_is_reported():
    def slow(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    with pytest.raises(ApiError, match="did not answer in time"):
        GatewayClient(BASE, transport=httpx.MockTransport(slow)).health()


@pytest.mark.parametrize("request_id", ["alice", "josé"])  # a header holds ASCII only
def test_predict_sends_features_and_request_id(mock, request_id):
    route = mock.post("/predict").respond(
        json={
            "prediction": 1,
            "probability": 0.9,
            "model_version": "v1",
            "route": "production",
            "request_id": request_id,
        }
    )
    out = GatewayClient(BASE).predict([1.0, 2.0], request_id)
    request = route.calls.last.request
    assert json.loads(request.content) == {"features": [1.0, 2.0], "request_id": request_id}
    assert out["model_version"] == "v1"


def test_configure_router_sends_only_the_given_fields(mock):
    route = mock.post("/admin/router").respond(json={"mode": "shadow"})
    GatewayClient(BASE, "t").configure_router(candidate_version="v2", mode="shadow")
    assert json.loads(route.calls.last.request.content) == {
        "clear_candidate": False,
        "candidate_version": "v2",
        "mode": "shadow",
    }


def test_clear_candidate(mock):
    route = mock.post("/admin/router").respond(json={"mode": "off"})
    GatewayClient(BASE, "t").configure_router(clear_candidate=True)
    assert json.loads(route.calls.last.request.content) == {"clear_candidate": True}


@pytest.mark.parametrize("action", ["promote", "rollback"])
def test_a_release_names_the_production_version_the_admin_saw(mock, action):
    route = mock.post(f"/admin/{action}").respond(json={})
    getattr(GatewayClient(BASE, "t"), action)("v3")
    assert json.loads(route.calls.last.request.content) == {"expected_production": "v3"}


@pytest.mark.parametrize(
    ("method", "path", "call"),
    [
        ("POST", "/admin/rollback", "rollback"),
        ("POST", "/admin/compare/reset", "reset_compare"),
        ("GET", "/admin/models", "models"),
    ],
)
def test_admin_paths(mock, method, path, call):
    route = mock.route(method=method, path=path).respond(json={"ok": True})
    assert getattr(GatewayClient(BASE, "t"), call)() == {"ok": True}
    assert route.called


def test_metrics_text(mock):
    mock.get("/metrics").respond(text="gateway_requests_total 3\n")
    assert "gateway_requests_total" in GatewayClient(BASE).metrics_text()


def test_validation_error_message_includes_the_status(mock):
    mock.post("/predict").respond(422, json={"detail": "expected 30 features, got 2"})
    with pytest.raises(ApiError, match=r"expected 30 features, got 2 \(422\)"):
        GatewayClient(BASE).predict([1.0, 2.0])
