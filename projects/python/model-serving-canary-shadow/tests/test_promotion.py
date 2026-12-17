# Author: Animesh Kumar Dubey

"""Guarded promotion: blocked when gates fail, allowed when they pass."""

from app.config import GateConfig


def shadow(client, headers, candidate):
    r = client.post(
        "/admin/router", json={"candidate_version": candidate, "mode": "shadow"}, headers=headers
    )
    assert r.status_code == 200, r.text


def send(client, rows, n, prefix="p"):
    for i in range(n):
        assert client.post(
            "/predict", json={"features": rows[i % len(rows)], "request_id": f"{prefix}-{i}"}
        ).status_code == 200


def failed_gates(resp) -> set[str]:
    checks = resp.json()["detail"]["promotion_gates"]["checks"]
    return {c["gate"] for c in checks if not c["passed"]}


def test_promote_without_candidate_is_blocked(client, admin_headers):
    resp = client.post("/admin/promote", headers=admin_headers)
    assert resp.status_code == 409
    assert "candidate_configured" in failed_gates(resp)


def test_promote_blocked_by_min_samples(client, admin_headers, rows, registry):
    shadow(client, admin_headers, "v2")
    send(client, rows, 5)  # gate needs 20
    resp = client.post("/admin/promote", headers=admin_headers)
    assert resp.status_code == 409
    assert "min_samples" in failed_gates(resp)
    assert registry.get_production() == "v1"
    assert client.get("/health").json()["production_version"] == "v1"


def test_promote_blocked_by_agreement(client, admin_headers, rows, registry):
    shadow(client, admin_headers, "v3")  # flipped model
    send(client, rows, 40)
    resp = client.post("/admin/promote", headers=admin_headers)
    assert resp.status_code == 409
    assert {"min_agreement", "max_mean_probability_delta"} <= failed_gates(resp)
    assert registry.get_production() == "v1"


def test_promote_blocked_by_error_rate(client, admin_headers, rows, registry):
    shadow(client, admin_headers, "v4")  # broken model
    send(client, rows, 40)
    resp = client.post("/admin/promote", headers=admin_headers)
    assert resp.status_code == 409
    assert "max_error_rate" in failed_gates(resp)
    assert registry.get_production() == "v1"
    assert 'gateway_promotions_blocked_total 1' in client.get("/metrics").text


def test_promote_allowed_when_gates_pass(client, admin_headers, rows, registry):
    shadow(client, admin_headers, "v2")
    send(client, rows, 40)
    report = client.get("/admin/compare", headers=admin_headers).json()
    assert report["promotion_gates"]["passed"] is True

    resp = client.post("/admin/promote", headers=admin_headers)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["promoted"] == "v2"
    assert body["previous_production"] == "v1"
    assert body["router"] == {
        "production_version": "v2",
        "candidate_version": None,
        "mode": "off",
        "canary_percent": 0.0,
    }
    assert registry.get_production() == "v2"
    assert registry.production_history() == ["v1"]
    served = client.post("/predict", json={"features": rows[0], "request_id": "x"}).json()
    assert (served["model_version"], served["route"]) == ("v2", "production")


def test_promote_after_canary_with_mirroring(client, admin_headers, rows, registry):
    client.post(
        "/admin/router",
        json={"candidate_version": "v2", "mode": "canary", "canary_percent": 20},
        headers=admin_headers,
    )
    send(client, rows, 40, prefix="canary")
    resp = client.post("/admin/promote", headers=admin_headers)
    assert resp.status_code == 200, resp.text
    assert registry.get_production() == "v2"


def test_gate_thresholds_are_configurable(make_client, admin_headers, rows):
    strict = make_client(gates=GateConfig(min_samples=20, min_agreement=1.01))
    shadow(strict, admin_headers, "v2")
    send(strict, rows, 25)
    resp = strict.post("/admin/promote", headers=admin_headers)
    assert resp.status_code == 409
    assert failed_gates(resp) == {"min_agreement"}


def test_offline_auc_gate_blocks_weaker_candidate(tmp_path, models, rows, admin_headers):
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.main import create_app
    from app.registry import LocalFileRegistry

    reg = LocalFileRegistry(tmp_path / "offline", "m")
    reg.register(models["baseline"], {"roc_auc": 0.99})
    reg.register(models["similar"], {"roc_auc": 0.95})  # agrees online, worse offline
    reg.set_production("v1")
    settings = Settings(
        registry_dir=tmp_path / "offline",
        model_name="m",
        admin_token=admin_headers["X-Admin-Token"],
        gates=GateConfig(min_samples=20),
    )
    client = TestClient(create_app(settings, reg))
    shadow(client, admin_headers, "v2")
    send(client, rows, 30)
    resp = client.post("/admin/promote", headers=admin_headers)
    assert resp.status_code == 409
    assert failed_gates(resp) == {"max_offline_auc_drop"}
