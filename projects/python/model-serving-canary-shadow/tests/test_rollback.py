# Author: Animesh Kumar Dubey

"""One step rollback to the previous production version, and state across restarts."""

from tests.test_promotion import send, shadow


def promote_v2(client, headers, rows):
    shadow(client, headers, "v2")
    send(client, rows, 30)
    assert client.post("/admin/promote", headers=headers).status_code == 200


def test_rollback_restores_previous_production(client, admin_headers, rows, registry):
    promote_v2(client, admin_headers, rows)
    assert registry.get_production() == "v2"

    resp = client.post("/admin/rollback", headers=admin_headers)
    assert resp.status_code == 200, resp.text
    assert resp.json()["rolled_back_from"] == "v2"
    assert resp.json()["production_version"] == "v1"
    assert registry.get_production() == "v1"
    assert registry.production_history() == []

    served = client.post("/predict", json={"features": rows[0], "request_id": "x"}).json()
    assert served["model_version"] == "v1"
    assert 'gateway_rollbacks_total 1' in client.get("/metrics").text


def test_rollback_without_history_is_rejected(client, admin_headers, registry):
    resp = client.post("/admin/rollback", headers=admin_headers)
    assert resp.status_code == 409
    assert registry.get_production() == "v1"


def test_rollback_stops_an_active_experiment(client, admin_headers, rows):
    promote_v2(client, admin_headers, rows)
    shadow(client, admin_headers, "v3")
    resp = client.post("/admin/rollback", headers=admin_headers)
    assert resp.json()["router"]["mode"] == "off"
    assert resp.json()["router"]["candidate_version"] is None


def test_production_and_router_state_survive_restart(make_client, admin_headers, rows):
    first = make_client()
    promote_v2(first, admin_headers, rows)
    shadow(first, admin_headers, "v3")

    second = make_client()  # new app instance over the same registry and state file
    health = second.get("/health").json()
    assert health["production_version"] == "v2"
    assert health["candidate_version"] == "v3"
    assert health["mode"] == "shadow"

    assert second.post("/admin/rollback", headers=admin_headers).status_code == 200
    third = make_client()
    assert third.get("/health").json()["production_version"] == "v1"
    assert third.get("/health").json()["mode"] == "off"
