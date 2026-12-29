# Author: Animesh Kumar Dubey

"""What /predict accepts, and what counts as an answer of a model."""

from __future__ import annotations

import json

import pytest

from tests.fakes import NanModel


def _records(client):
    client.app.state.service.mirrors.wait(5)
    return client.app.state.service.log.snapshot()


@pytest.mark.parametrize("value", ["NaN", '"nan"', "Infinity", "1e400", "1e39", "-1e39"])
def test_numbers_that_no_model_can_read_are_refused(client, admin_headers, rows, value):
    client.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
                headers=admin_headers)
    row = json.dumps([0.125, *rows[0][1:]])
    resp = client.post("/predict", content='{"features": ' + row.replace("0.125", value, 1) + "}",
                       headers={"Content-Type": "application/json"})
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"][0]["loc"][:2] == ["body", "features"]
    assert _records(client) == []  # and it is no evidence against the candidate


def test_long_lists_and_large_bodies_are_refused(client):
    assert client.post("/predict", json={"features": [0.5] * 100_000}).status_code == 422
    body = b'{"features": [' + b"0.5," * 1_250_000 + b"0.5]}"
    assert client.post("/predict", content=body).status_code == 413
    # the same without a Content-Length
    chunks = (body[i:i + 65536] for i in range(0, len(body), 65536))
    resp = client.post("/predict", content=chunks, headers={"Content-Type": "application/json"})
    assert resp.status_code == 413 and "1000000 bytes" in resp.json()["detail"]


@pytest.mark.parametrize("bad", ["a\x00b", "x" * 201, "line\nbreak", "\ud800"])
def test_ids_that_the_log_cannot_store_are_refused(client, rows, bad):
    resp = client.post("/predict", content=json.dumps({"features": rows[0], "request_id": bad}),
                       headers={"Content-Type": "application/json"})
    assert resp.status_code == 422
    assert _records(client) == []


def test_the_header_id_has_the_same_limits_and_the_same_bucket(client, admin_headers, rows):
    long_id = client.post("/predict", json={"features": rows[0]},
                          headers={"X-Request-ID": "x" * 201})
    assert long_id.status_code == 422 and "200 characters" in long_id.json()["detail"]
    client.post("/admin/router", json={"candidate_version": "v2", "mode": "canary",
                                       "canary_percent": 50}, headers=admin_headers)
    for name in ("José", "ÉMILIE", "渡辺", "customer 42"):
        by_header = client.post("/predict", json={"features": rows[0]},
                                headers={"X-Request-ID": name.encode()}).json()
        by_body = client.post("/predict", json={"features": rows[0], "request_id": name}).json()
        assert by_header == by_body and by_body["request_id"] == name


def test_an_answer_of_nan_is_an_error_of_the_model(client, registry, models, admin_headers, rows):
    registry.register(NanModel(models["baseline"]))  # v5
    client.post("/admin/router", json={"candidate_version": "v5", "mode": "shadow"},
                headers=admin_headers)
    for i in range(25):
        assert client.post("/predict", json={"features": rows[i]}).status_code == 200
    report = client.get("/admin/compare", headers=admin_headers).json()
    assert (report["versions"]["v5"]["errors"], report["paired_samples"]) == (25, 0)
    gates = {c["gate"]: c["passed"] for c in report["promotion_gates"]["checks"]}
    assert gates["max_error_rate"] is False

    client.post("/admin/router", json={"mode": "canary", "canary_percent": 100},
                headers=admin_headers)
    assert client.post("/predict", json={"features": rows[0]}).status_code == 500


def test_every_call_of_a_caller_is_counted(client, admin_headers, rows):
    client.post("/admin/router", json={"candidate_version": "v3", "mode": "shadow"},
                headers=admin_headers)
    for row in rows[:2]:
        client.post("/predict", json={"features": row, "request_id": "customer-42"})
    report = client.get("/admin/compare", headers=admin_headers).json()
    assert (report["paired_samples"], report["versions"]["v3"]["requests"]) == (2, 2)
    # and each pair compares one input: v3 inverts v1's probability
    by_call = {}
    for r in _records(client):
        by_call.setdefault(r.request_id, []).append(r.probability)
    assert all(sum(pair) == pytest.approx(1) for pair in by_call.values())
