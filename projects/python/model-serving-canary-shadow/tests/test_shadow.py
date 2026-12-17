# Author: Animesh Kumar Dubey

"""Shadow mode must never change what callers receive."""


def responses(client, rows, prefix="s"):
    out = []
    for i, row in enumerate(rows):
        resp = client.post("/predict", json={"features": row, "request_id": f"{prefix}-{i}"})
        assert resp.status_code == 200
        body = resp.json()
        out.append((body["prediction"], body["probability"], body["model_version"]))
    return out


def test_shadow_with_disagreeing_candidate_does_not_change_results(client, admin_headers, rows):
    baseline = responses(client, rows)
    client.post(
        "/admin/router",
        json={"candidate_version": "v3", "mode": "shadow"},  # v3 inverts every probability
        headers=admin_headers,
    )
    shadowed = responses(client, rows)
    assert shadowed == baseline

    report = client.get("/admin/compare", headers=admin_headers).json()
    assert report["paired_samples"] == len(rows)
    assert report["agreement_rate"] == 0.0  # the candidate disagreed every time


def test_shadow_with_failing_candidate_still_serves(client, admin_headers, rows):
    baseline = responses(client, rows[:30])
    client.post(
        "/admin/router",
        json={"candidate_version": "v4", "mode": "shadow"},  # v4 raises on every call
        headers=admin_headers,
    )
    assert responses(client, rows[:30]) == baseline

    report = client.get("/admin/compare", headers=admin_headers).json()
    assert report["versions"]["v4"]["errors"] == 30
    assert report["versions"]["v4"]["error_rate"] == 1.0
    assert report["versions"]["v1"]["errors"] == 0
    metrics = client.get("/metrics").text
    assert 'gateway_prediction_errors_total{role="mirror",version="v4"} 30' in metrics


def test_compare_report_shape(client, admin_headers, rows):
    client.post(
        "/admin/router", json={"candidate_version": "v2", "mode": "shadow"}, headers=admin_headers
    )
    responses(client, rows[:50])
    report = client.get("/admin/compare", headers=admin_headers).json()
    assert report["mode"] == "shadow"
    assert report["paired_samples"] == 50
    assert 0.9 <= report["agreement_rate"] <= 1.0
    assert report["mean_probability_delta"] >= 0
    for version in ("v1", "v2"):
        stats = report["versions"][version]
        assert stats["requests"] == 50
        assert stats["latency_ms"]["p50"] is not None
        assert stats["latency_ms"]["p95"] >= stats["latency_ms"]["p50"]
    assert report["versions"]["v1"]["served"] == 50
    assert report["versions"]["v2"]["mirrored"] == 50
    assert {c["gate"] for c in report["promotion_gates"]["checks"]} >= {
        "min_samples",
        "min_agreement",
        "max_error_rate",
    }


def test_changing_candidate_resets_the_comparison(client, admin_headers, rows):
    client.post(
        "/admin/router", json={"candidate_version": "v2", "mode": "shadow"}, headers=admin_headers
    )
    responses(client, rows[:10])
    client.post("/admin/router", json={"candidate_version": "v3"}, headers=admin_headers)
    report = client.get("/admin/compare", headers=admin_headers).json()
    assert report["paired_samples"] == 0
