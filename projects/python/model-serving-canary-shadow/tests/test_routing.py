# Author: Animesh Kumar Dubey

"""Routing per mode, request validation, health and metrics."""


def set_router(client, headers, **body):
    resp = client.post("/admin/router", json=body, headers=headers)
    assert resp.status_code == 200, resp.text
    return resp.json()


def log_size(client) -> int:
    return len(client.app.state.service.log)


def test_off_mode_serves_production_only(client, rows):
    resp = client.post("/predict", json={"features": rows[0], "request_id": "a"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["model_version"] == "v1"
    assert body["route"] == "production"
    assert body["prediction"] in (0, 1)
    assert 0.0 <= body["probability"] <= 1.0
    assert log_size(client) == 1  # nothing mirrored


def test_shadow_mode_serves_production_and_scores_candidate(client, admin_headers, rows):
    set_router(client, admin_headers, candidate_version="v2", mode="shadow")
    body = client.post("/predict", json={"features": rows[0], "request_id": "a"}).json()
    assert body["model_version"] == "v1"
    assert body["route"] == "shadow"
    records = client.app.state.service.log.snapshot()
    assert [(r.version, r.role) for r in records] == [("v1", "served"), ("v2", "mirror")]


def test_canary_full_and_zero_percent(client, admin_headers, rows):
    set_router(client, admin_headers, candidate_version="v2", mode="canary", canary_percent=100)
    body = client.post("/predict", json={"features": rows[0], "request_id": "a"}).json()
    assert (body["model_version"], body["route"]) == ("v2", "canary")

    set_router(client, admin_headers, canary_percent=0)
    body = client.post("/predict", json={"features": rows[0], "request_id": "a"}).json()
    assert (body["model_version"], body["route"]) == ("v1", "production")


def test_turning_mode_off_returns_to_production(client, admin_headers, rows):
    set_router(client, admin_headers, candidate_version="v2", mode="canary", canary_percent=100)
    set_router(client, admin_headers, mode="off")
    body = client.post("/predict", json={"features": rows[0], "request_id": "a"}).json()
    assert (body["model_version"], body["route"]) == ("v1", "production")


def test_request_id_header_is_used_when_body_has_none(client, rows):
    resp = client.post("/predict", json={"features": rows[0]}, headers={"X-Request-ID": "hdr-1"})
    assert resp.json()["request_id"] == "hdr-1"
    generated = client.post("/predict", json={"features": rows[0]}).json()["request_id"]
    assert len(generated) == 32


def test_wrong_feature_count_is_rejected(client):
    resp = client.post("/predict", json={"features": [1.0, 2.0]})
    assert resp.status_code == 422
    assert "expected 30 features" in resp.json()["detail"]


def test_empty_features_rejected(client):
    assert client.post("/predict", json={"features": []}).status_code == 422


def test_router_validation(client, admin_headers):
    r = client.post("/admin/router", json={"mode": "shadow"}, headers=admin_headers)
    assert r.status_code == 409
    r = client.post("/admin/router", json={"candidate_version": "v99"}, headers=admin_headers)
    assert r.status_code == 404
    r = client.post("/admin/router", json={"candidate_version": "v1"}, headers=admin_headers)
    assert r.status_code == 409
    r = client.post("/admin/router", json={"canary_percent": 150}, headers=admin_headers)
    assert r.status_code == 422
    r = client.post("/admin/router", json={"mode": "sideways"}, headers=admin_headers)
    assert r.status_code == 422


def test_health_and_metrics(client, admin_headers, rows):
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert health.json()["production_version"] == "v1"

    set_router(client, admin_headers, candidate_version="v2", mode="shadow")
    for i in range(3):
        client.post("/predict", json={"features": rows[i], "request_id": f"m{i}"})
    text = client.get("/metrics").text
    assert 'gateway_requests_total{route="shadow",version="v1"} 3' in text
    assert 'gateway_mirror_predictions_total{version="v2"} 3' in text
    assert 'gateway_router_mode{mode="shadow"} 1' in text
    assert "# TYPE gateway_requests_total counter" in text


def test_health_reports_no_model_on_empty_registry(tmp_path):
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.main import create_app

    settings = Settings(registry_dir=tmp_path / "empty", admin_token="t")
    client = TestClient(create_app(settings))
    assert client.get("/health").status_code == 503
    assert client.post("/predict", json={"features": [1.0]}).status_code == 503
