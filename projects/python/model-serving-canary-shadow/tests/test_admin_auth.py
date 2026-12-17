# Author: Animesh Kumar Dubey

"""Admin endpoints require the X-Admin-Token header."""

import pytest

ADMIN_ENDPOINTS = [
    ("get", "/admin/router"),
    ("post", "/admin/router"),
    ("get", "/admin/compare"),
    ("post", "/admin/compare/reset"),
    ("post", "/admin/promote"),
    ("post", "/admin/rollback"),
    ("get", "/admin/models"),
]


@pytest.mark.parametrize("method,path", ADMIN_ENDPOINTS)
def test_missing_token_is_rejected(client, method, path):
    kwargs = {"json": {}} if method == "post" else {}
    assert getattr(client, method)(path, **kwargs).status_code == 401


@pytest.mark.parametrize("method,path", ADMIN_ENDPOINTS)
def test_wrong_token_is_rejected(client, method, path):
    kwargs = {"json": {}} if method == "post" else {}
    resp = getattr(client, method)(path, headers={"X-Admin-Token": "nope"}, **kwargs)
    assert resp.status_code == 401


def test_valid_token_is_accepted(client, admin_headers):
    assert client.get("/admin/router", headers=admin_headers).status_code == 200
    assert client.get("/admin/compare", headers=admin_headers).status_code == 200
    models = client.get("/admin/models", headers=admin_headers).json()
    assert [v["version"] for v in models["versions"]] == ["v1", "v2", "v3", "v4"]
    assert models["production_version"] == "v1"


def test_admin_disabled_when_no_token_configured(make_client):
    client = make_client(admin_token=None)
    resp = client.get("/admin/router", headers={"X-Admin-Token": "anything"})
    assert resp.status_code == 503


def test_public_endpoints_need_no_token(client, rows):
    assert client.get("/health").status_code == 200
    assert client.get("/metrics").status_code == 200
    assert client.post("/predict", json={"features": rows[0]}).status_code == 200
