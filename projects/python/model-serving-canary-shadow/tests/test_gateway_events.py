# Author: Animesh Kumar Dubey

"""The gateway publishes prediction.logged and release events (Kafka faked)."""

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from app.config import GateConfig, Settings
from app.events import MODEL_PROMOTED, MODEL_ROLLED_BACK, PREDICTION_LOGGED
from app.events.codec import decode
from app.main import create_app
from tests.conftest import ADMIN_TOKEN, MODEL_NAME
from tests.kafka_fakes import FakeProducer

PREDICTIONS, RELEASES = "model-serving.predictions", "model-serving.releases"


@pytest.fixture
def kafka_client(tmp_path, registry):
    made = []

    def _make(mode: str = "ok"):
        producer = FakeProducer(mode=mode)
        settings = Settings(registry_dir=tmp_path / "registry", model_name=MODEL_NAME,
                            admin_token=ADMIN_TOKEN, router_state_file=tmp_path / "state.json",
                            gates=GateConfig(min_samples=20), replica_id="gw-a")
        client = TestClient(create_app(settings, registry, kafka_producer=producer))
        made.append(client)
        return client, producer

    yield _make
    for client in made:  # graceful shutdown: stops the poll thread and flushes
        client.app.state.service.close()


def flush(client):
    client.app.state.service.events.publisher.poll()


def test_served_and_shadow_records_share_a_key_and_partition(kafka_client, admin_headers, rows):
    client, producer = kafka_client()
    client.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
                headers=admin_headers)
    for i in range(5):
        client.post("/predict", json={"features": rows[i], "request_id": f"caller-{i}"})
    flush(client)
    msgs = producer.on(PREDICTIONS)
    assert len(msgs) == 10
    by_key: dict[bytes, list] = {}
    for m in msgs:
        by_key.setdefault(m.key(), []).append(m)
    for key, pair in by_key.items():
        events = [decode(m, PREDICTION_LOGGED, key_field="request_id").payload for m in pair]
        assert {e["role"] for e in events} == {"served", "mirror"}
        assert {e["version"] for e in events} == {"v1", "v2"}
        assert len({m.partition() for m in pair}) == 1  # same key, same partition
        assert len({e["window_id"] for e in events}) == 1
        assert {e["replica"] for e in events} == {"gw-a"}
    # in memory mode the local report still works next to Kafka
    assert client.get("/admin/compare", headers=admin_headers).json()["paired_samples"] == 5


def test_release_events_are_keyed_by_model_name(kafka_client, admin_headers, rows):
    client, producer = kafka_client()
    client.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
                headers=admin_headers)
    for i in range(25):
        client.post("/predict", json={"features": rows[i], "request_id": f"r-{i}"})
    assert client.post("/admin/promote", headers=admin_headers).status_code == 200
    assert client.post("/admin/rollback", headers=admin_headers).status_code == 200
    flush(client)
    releases = producer.on(RELEASES)
    assert [m.key() for m in releases] == [MODEL_NAME.encode()] * 2
    promoted = decode(releases[0], MODEL_PROMOTED, key_field="model_name").payload
    rolled = decode(releases[1], MODEL_ROLLED_BACK, key_field="model_name").payload
    assert (promoted["from_version"], promoted["to_version"]) == ("v1", "v2")
    assert promoted["evidence"]["paired_samples"] == 25
    assert (rolled["from_version"], rolled["to_version"]) == ("v2", "v1")


def test_a_full_producer_buffer_never_fails_a_prediction(kafka_client, admin_headers, rows):
    client, _ = kafka_client(mode="buffer_full")
    client.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
                headers=admin_headers)
    resp = client.post("/predict", json={"features": rows[0], "request_id": "x"})
    assert resp.status_code == 200 and resp.json()["model_version"] == "v1"
    metrics = client.get("/metrics").text
    assert 'gateway_kafka_events{outcome="dropped_buffer_full"} 2' in metrics


def test_a_broker_that_is_down_is_counted_not_raised(kafka_client, rows):
    client, _ = kafka_client(mode="down")
    assert client.post("/predict", json={"features": rows[0], "request_id": "x"}).status_code == 200
    flush(client)
    assert 'gateway_kafka_events{outcome="delivery_failed"} 1' in client.get("/metrics").text


def test_each_call_has_its_own_id_and_the_header_keeps_the_callers(kafka_client, rows):
    client, producer = kafka_client()
    for _ in range(2):
        client.post("/predict", json={"features": rows[0], "request_id": "customer-42"})
    flush(client)
    msgs = producer.on(PREDICTIONS)
    payloads = [json.loads(m.value()) for m in msgs]
    assert len({p["request_id"] for p in payloads}) == 2  # two calls, two records
    assert {p["route"] for p in payloads} == {"production"}
    assert {dict(m.headers())["correlation-id"] for m in msgs} == {b"customer-42"}
