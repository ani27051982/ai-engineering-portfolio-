# Author: Animesh Kumar Dubey

"""Router changes, promotions and rollbacks that must be refused, or survive a failure."""

from __future__ import annotations

import threading

import pytest

from app.comparison import PredictionRecord, build_report
from app.config import GateConfig
from app.gates import evaluate_gates
from app.router_store import RouterStoreUnavailable
from app.routing import Mode, RouterState
from tests.fakes import BrokenModel
from tests.test_promotion import send, shadow


def _router(client, headers, **change):
    return client.post("/admin/router", json=change, headers=headers)


def test_a_candidate_with_other_inputs_is_refused(client, registry, admin_headers):
    registry.register(BrokenModel(20))  # v5; production reads 30 features
    before = client.get("/health").json()
    r = _router(client, admin_headers, candidate_version="v5", mode="canary", canary_percent=100)
    assert r.status_code == 409 and "needs 20 features" in r.json()["detail"]
    assert client.get("/health").json() == before


def test_a_candidate_that_cannot_be_loaded_is_refused(client, registry, admin_headers):
    (registry.versions_dir / "v2" / "model.joblib").write_bytes(b"damaged")
    r = _router(client, admin_headers, candidate_version="v2", mode="shadow")
    assert r.status_code == 409 and "cannot be loaded" in r.json()["detail"]
    assert client.get("/health").json()["candidate_version"] is None


def test_a_new_candidate_does_not_inherit_the_share_of_the_old_one(client, admin_headers):
    _router(client, admin_headers, candidate_version="v2", mode="canary", canary_percent=50)
    changed = _router(client, admin_headers, candidate_version="v3").json()
    assert (changed["mode"], changed["canary_percent"]) == ("off", 0.0)
    # said in the same call, it applies; and naming the same candidate again changes nothing
    set_now = _router(client, admin_headers, candidate_version="v2", mode="canary",
                      canary_percent=5).json()
    assert (set_now["mode"], set_now["canary_percent"]) == ("canary", 5.0)
    assert _router(client, admin_headers, candidate_version="v2").json() == set_now


def test_a_rollback_to_a_damaged_model_changes_nothing(make_client, registry, admin_headers):
    registry.set_production("v2")
    (registry.versions_dir / "v1" / "model.joblib").write_bytes(b"damaged")
    client = make_client()
    r = client.post("/admin/rollback", headers=admin_headers)
    assert r.status_code == 409 and "nothing was changed" in r.json()["detail"]
    assert (registry.get_production(), registry.production_history()) == ("v2", ["v1"])
    assert client.get("/health").json()["production_version"] == "v2"


def test_a_rollback_sent_twice_goes_back_once(make_client, registry, admin_headers):
    registry.set_production("v2")
    registry.set_production("v3")
    client = make_client()
    body = {"expected_production": "v3"}
    first = client.post("/admin/rollback", json=body, headers=admin_headers)
    again = client.post("/admin/rollback", json=body, headers=admin_headers)
    assert (first.status_code, again.status_code) == (200, 409)
    assert "production is v2, not v3" in again.json()["detail"]
    assert registry.get_production() == "v2"


def test_a_promotion_names_the_production_version_it_replaces(client, registry, admin_headers,
                                                              rows):
    shadow(client, admin_headers, "v2")
    send(client, rows, 30)
    r = client.post("/admin/promote", json={"expected_production": "v3"}, headers=admin_headers)
    assert r.status_code == 409 and registry.get_production() == "v1"
    r = client.post("/admin/promote", json={"expected_production": "v1"}, headers=admin_headers)
    assert r.status_code == 200 and registry.get_production() == "v2"


def test_production_that_moves_during_the_report_blocks_the_promotion(client, registry, rows,
                                                                      admin_headers, monkeypatch):
    shadow(client, admin_headers, "v2")
    send(client, rows, 30)
    service = client.app.state.service
    report = service._report

    def slow_report(state):
        result = report(state)
        registry.set_production("v3")  # somebody else, meanwhile
        return result

    monkeypatch.setattr(service, "_report", slow_report)
    r = client.post("/admin/promote", headers=admin_headers)
    assert r.status_code == 409 and "production is v3, not v1" in r.json()["detail"]
    assert registry.get_production() == "v3"


@pytest.mark.parametrize("action", ["promote", "rollback"])
def test_a_router_store_that_fails_after_the_release_does_not_hide_it(
        client, registry, admin_headers, rows, monkeypatch, action):
    shadow(client, admin_headers, "v2")
    send(client, rows, 30)
    if action == "rollback":
        assert client.post("/admin/promote", headers=admin_headers).status_code == 200
    events = []

    class Events:
        def stats(self): return {}
        def promoted(self, *args): events.append("promote")
        def rolled_back(self, *args): events.append("rollback")

    def down(state):
        raise RouterStoreUnavailable("redis is gone")

    service = client.app.state.service
    service.events = Events()
    monkeypatch.setattr(service.store, "put", down)
    r = client.post(f"/admin/{action}", headers=admin_headers)
    assert r.status_code == 200, r.text
    assert events == [action]
    assert registry.get_production() == ("v2" if action == "promote" else "v1")
    counter = {"promote": "gateway_promotions_total", "rollback": "gateway_rollbacks_total"}[action]
    assert f"{counter} 1" in client.get("/metrics").text


def _pairs(n, errors=0, disagree=0):
    for i in range(n):
        yield PredictionRecord(f"r{i}", "v1", "served", "shadow", 1, 0.9, 1.0)
        failed = i < errors
        yield PredictionRecord(f"r{i}", "v2", "mirror", "shadow",
                               None if failed else int(i < n - disagree),
                               None if failed else 0.9, 1.0, error="boom" if failed else None)


@pytest.mark.parametrize("change, gate", [({"errors": 1004}, "max_error_rate"),
                                          ({"disagree": 10_004}, "min_agreement")])
def test_gates_compare_exact_values(change, gate):
    """1.004 percent errors and 89.996 percent agreement both miss their limit."""
    gates = GateConfig(min_samples=20, max_error_rate=0.01, min_agreement=0.9)
    result = evaluate_gates(build_report(list(_pairs(100_000, **change)), "v1", "v2"), gates)
    assert {c["gate"] for c in result["checks"] if not c["passed"]} == {gate}


def test_a_bad_candidate_can_always_be_switched_off(client, registry, admin_headers):
    """The previous version accepted a candidate with other inputs: it may be live now."""
    registry.register(BrokenModel(20))  # v5; production reads 30 features
    service = client.app.state.service
    service.store.put(RouterState("v1", "v5", Mode.CANARY, 100.0, window_id="w"))
    r = _router(client, admin_headers, mode="off")
    assert r.status_code == 200 and r.json()["mode"] == "off"
    assert _router(client, admin_headers, mode="canary").status_code == 409


def test_a_candidate_that_hangs_does_not_pass_on_its_earlier_answers(client, admin_headers, rows,
                                                                     monkeypatch):
    shadow(client, admin_headers, "v2")
    service = client.app.state.service
    send(client, rows, 100)
    assert service.mirrors.wait(20)
    score, go_on = service._score, threading.Event()

    def hangs(version, features):
        if version == "v2":
            go_on.wait(60)
        return score(version, features)

    monkeypatch.setattr(service, "_score", hangs)
    monkeypatch.setattr(service.mirrors._queue, "maxsize", 1)
    try:
        send(client, rows, 20)  # 4 threads hang and 1 copy waits: 14 or more are dropped
        # a busy moment is no fault of the candidate...
        assert client.get("/admin/compare", headers=admin_headers).json()[
            "versions"]["v2"]["errors"] == 0
        monkeypatch.setattr("app.mirror.STUCK_AFTER_S", 0.0)  # ...but this goes on
        send(client, rows, 5)
        r = client.post("/admin/promote", headers=admin_headers)
    finally:
        go_on.set()
    assert r.status_code == 409
    failed = {c["gate"] for c in r.json()["detail"]["promotion_gates"]["checks"]
              if not c["passed"]}
    assert failed == {"max_error_rate"}
