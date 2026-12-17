# Author: Animesh Kumar Dubey

"""Canary split: deterministic per routing key, approximately the configured share."""

import pytest

from app.routing import Mode, Route, RouterState, bucket_for, choose_route


def canary_state(percent: float) -> RouterState:
    return RouterState("v1", "v2", Mode.CANARY, percent)


def test_bucket_is_deterministic_and_in_range():
    for key in ("a", "customer-42", "x" * 100):
        b = bucket_for(key)
        assert b == bucket_for(key)
        assert 0 <= b < 100


def test_same_key_always_gets_same_route():
    state = canary_state(30)
    for i in range(500):
        key = f"user-{i}"
        first = choose_route(state, key)
        assert all(choose_route(state, key) == first for _ in range(5))


@pytest.mark.parametrize("percent", [5, 20, 50, 80])
def test_share_is_close_to_configured_percent(percent):
    state = canary_state(percent)
    n = 20_000
    hits = sum(choose_route(state, f"req-{i}").route is Route.CANARY for i in range(n))
    assert abs(hits / n * 100 - percent) < 1.5


def test_raising_percent_only_adds_callers_to_canary():
    """A caller already on the canary stays there when the percentage grows."""
    keys = [f"k{i}" for i in range(2000)]
    at_10 = {k for k in keys if choose_route(canary_state(10), k).route is Route.CANARY}
    at_25 = {k for k in keys if choose_route(canary_state(25), k).route is Route.CANARY}
    assert at_10 <= at_25


def test_mirror_flag_controls_background_scoring():
    with_mirror = choose_route(canary_state(100), "k", canary_mirror=True)
    assert with_mirror.mirror_version == "v1"
    without = choose_route(canary_state(100), "k", canary_mirror=False)
    assert without.mirror_version is None


def test_api_canary_is_sticky_and_split(client, admin_headers, rows):
    r = client.post(
        "/admin/router",
        json={"candidate_version": "v2", "mode": "canary", "canary_percent": 25},
        headers=admin_headers,
    )
    assert r.status_code == 200

    def version(rid):
        return client.post("/predict", json={"features": rows[0], "request_id": rid}).json()[
            "model_version"
        ]

    for rid in ("alice", "bob", "carol"):
        assert len({version(rid) for _ in range(5)}) == 1

    served = [version(f"caller-{i}") for i in range(400)]
    share = served.count("v2") / len(served)
    assert 0.18 < share < 0.32


def test_api_canary_without_mirror_scores_once(make_client, admin_headers, rows):
    client = make_client(canary_mirror=False)
    client.post(
        "/admin/router",
        json={"candidate_version": "v2", "mode": "canary", "canary_percent": 50},
        headers=admin_headers,
    )
    for i in range(20):
        client.post("/predict", json={"features": rows[i], "request_id": f"r{i}"})
    records = client.app.state.service.log.snapshot()
    assert len(records) == 20
    assert all(r.role == "served" for r in records)
