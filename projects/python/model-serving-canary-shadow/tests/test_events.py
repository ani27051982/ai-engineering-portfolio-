# Author: Animesh Kumar Dubey

"""Event schemas, record encoding and decoding, client settings and the async publisher."""

from __future__ import annotations

import json

import pytest

from app.comparison import PredictionRecord
from app.config import Settings
from app.events import MODEL_PROMOTED, MODEL_ROLLED_BACK, PREDICTION_LOGGED
from app.events.codec import PoisonMessage, decode, encode
from app.events.kafka import PARTITION_EOF, consumer_config, producer_config, topic_specs
from app.events.publishers import (
    MSG_SIZE_TOO_LARGE,
    AsyncPublisher,
    PublishError,
    SyncPublisher,
)
from app.events.schemas import SchemaError, registry
from app.events.sink import prediction_payload
from tests.kafka_fakes import FakeMessage, FakeProducer

TOPIC = "model-serving.predictions"


def record(**overrides) -> PredictionRecord:
    base = dict(request_id="customer-42", version="v1", role="served", route="shadow",
                prediction=1, probability=0.97, latency_ms=0.42, window_id="w1",
                model_name="m", replica="gw-a")
    return PredictionRecord(**(base | overrides))


def as_message(rec, key=None, headers=None, value=None) -> FakeMessage:
    return FakeMessage(rec.topic, 0, 0, rec.key if key is None else key,
                       rec.value if value is None else value,
                       rec.headers if headers is None else headers)


def test_every_event_type_has_a_v1_schema():
    assert registry().types() == sorted([MODEL_PROMOTED, MODEL_ROLLED_BACK, PREDICTION_LOGGED])
    for event_type in registry().types():
        assert registry().latest(event_type) == 1


def test_prediction_logged_record_shape():
    rec = encode(PREDICTION_LOGGED, TOPIC, "customer-42", prediction_payload(record()),
                 correlation_id="customer-42")
    assert rec.topic == TOPIC and rec.key == b"customer-42"
    assert dict(rec.headers) == {
        "event-type": b"prediction.logged",
        "schema-version": b"1",
        "content-type": b"application/json",
        "producer": b"model-serving",
        "correlation-id": b"customer-42",
    }
    payload = json.loads(rec.value)
    assert payload["window_id"] == "w1" and payload["probability"] == 0.97
    assert payload["occurred_at"].endswith("Z")
    assert decode(as_message(rec), PREDICTION_LOGGED, key_field="request_id").payload == payload


@pytest.mark.parametrize("change", [
    {"probability": 1.2},                                   # out of range
    {"role": "canary"},                                     # not a role
    {"prediction": None},                                   # no error, so a prediction is required
    {"error": "boom"},                                      # an error, so no prediction allowed
    {"version": "latest"},                                  # versions are vN
])
def test_invalid_payloads_are_refused_before_producing(change):
    payload = prediction_payload(record()) | change
    with pytest.raises(SchemaError):
        encode(PREDICTION_LOGGED, TOPIC, "customer-42", payload)


def test_error_records_are_valid_without_a_prediction():
    payload = prediction_payload(record(prediction=None, probability=None, error="RuntimeError()"))
    encode(PREDICTION_LOGGED, TOPIC, "customer-42", payload)


def test_poison_messages_are_recognised():
    rec = encode(PREDICTION_LOGGED, TOPIC, "customer-42", prediction_payload(record()))
    headers = dict(rec.headers)
    cases = [
        as_message(rec, value=b"{not json"),
        as_message(rec, key=b"someone-else"),
        as_message(rec, headers=[(k, v) for k, v in rec.headers if k != "schema-version"]),
        as_message(rec, headers=list((headers | {"schema-version": b"9"}).items())),
        as_message(rec, headers=list((headers | {"event-type": b"model.promoted"}).items())),
        as_message(rec, value=json.dumps({"request_id": "customer-42"}).encode()),
    ]
    for msg in cases:
        with pytest.raises(PoisonMessage):
            decode(msg, PREDICTION_LOGGED, key_field="request_id")


def test_compression_can_be_chosen(monkeypatch):
    s = Settings(kafka_bootstrap_servers="localhost:9092")
    assert producer_config(s, "gateway")["compression.type"] == "lz4"
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "ns.servicebus.windows.net:9093")
    monkeypatch.setenv("KAFKA_COMPRESSION", "gzip")  # Azure Event Hubs
    for role in ("gateway", "log-consumer"):
        assert producer_config(Settings.from_env(), role)["compression.type"] == "gzip"
    monkeypatch.setenv("KAFKA_COMPRESSION", "gzp")
    with pytest.raises(ValueError, match="KAFKA_COMPRESSION"):
        Settings.from_env()


def test_client_settings():
    s = Settings(kafka_bootstrap_servers="localhost:9092")
    prod = producer_config(s, "gateway")
    assert (prod["acks"], prod["enable.idempotence"]) == ("all", True)
    assert prod["queue.buffering.max.messages"] == 100_000
    cons = consumer_config(s)
    assert cons["enable.auto.commit"] is False and cons["group.id"] == "model-serving-log-writer"
    assert {t.name: t.partitions for t in topic_specs(s)} == {
        "model-serving.predictions": 6, "model-serving.predictions.dlq": 1,
        "model-serving.releases": 1}
    with pytest.raises(ValueError):
        producer_config(Settings(), "gateway")


def test_error_codes_match_the_library():
    from confluent_kafka import KafkaError

    assert PARTITION_EOF == KafkaError._PARTITION_EOF
    assert MSG_SIZE_TOO_LARGE == KafkaError.MSG_SIZE_TOO_LARGE


def test_async_publisher_never_raises_and_counts():
    rec = encode(PREDICTION_LOGGED, TOPIC, "customer-42", prediction_payload(record()))
    ok = AsyncPublisher(FakeProducer(), start_thread=False)
    assert ok.publish(rec) is True
    ok.poll()
    assert ok.stats()["delivered"] == 1

    full = AsyncPublisher(FakeProducer(mode="buffer_full"), start_thread=False)
    assert full.publish(rec) is False
    assert full.stats()["dropped_buffer_full"] == 1

    down = AsyncPublisher(FakeProducer(mode="down"), start_thread=False)
    assert down.publish(rec) is True
    down.poll()
    assert down.stats()["delivery_failed"] == 1
    assert down.close(0.1) == 0


def test_sync_publisher_raises_when_delivery_fails():
    rec = encode(PREDICTION_LOGGED, TOPIC, "customer-42", prediction_payload(record()))
    SyncPublisher(FakeProducer()).publish(rec)
    with pytest.raises(PublishError):
        SyncPublisher(FakeProducer(mode="down")).publish(rec)
    with pytest.raises(PublishError):
        SyncPublisher(FakeProducer(mode="buffer_full")).publish(rec)
