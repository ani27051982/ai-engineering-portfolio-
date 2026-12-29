# Unit tests for settings from the environment (Kafka SASL and TLS, Redis TLS), the JSON
# line logs with request ids, the Prometheus endpoint, health checks and migration files.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import io
import json
import logging

import pytest

from ledger.config import ConfigError, KafkaSecurity, Settings, postgres_sslmode, redis_tls_options
from ledger.db import discover
from ledger.logging_setup import configure_logging
from ledger.metrics import Metrics


def test_defaults_are_offline():
    s = Settings.from_env()
    assert s.database_url is None and s.redis_url is None and not s.kafka_on
    assert (s.default_fee_bps, s.default_fee_fixed) == (290, 30)
    assert s.topic_payment_events == "ledger-py.payment-events.v1"
    assert s.statements_group == "ledger-py.merchant-statements"


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("DEFAULT_FEE_BPS", "199")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "b:9096")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "sasl_ssl")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "scram-sha-512")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "ledger")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "s3cret")
    s = Settings.from_env()
    assert s.default_fee_bps == 199 and s.kafka_on
    conf = s.kafka_security.client_config()
    assert conf["security.protocol"] == "SASL_SSL" and conf["sasl.mechanism"] == "SCRAM-SHA-512"
    assert "s3cret" not in repr(s)


@pytest.mark.parametrize(
    "security",
    [
        KafkaSecurity(protocol="SASL_SSL", sasl_mechanism="PLAIN"),
        KafkaSecurity(protocol="NOPE"),
        KafkaSecurity(protocol="PLAINTEXT", ssl_ca_location="/ca.pem"),
    ],
)
def test_bad_kafka_security_is_refused(security):
    with pytest.raises(ConfigError):
        security.validate()


def test_bad_numbers_are_refused(monkeypatch):
    monkeypatch.setenv("DEFAULT_FEE_BPS", "lots")
    with pytest.raises(ConfigError):
        Settings.from_env()


@pytest.mark.parametrize(("name", "value"), [("KAFKA_COMPRESSION", "rar"), ("DB_POOL_TIMEOUT_S", "0")])
def test_values_out_of_range_are_refused(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ConfigError, match=name):
        Settings.from_env()


def test_redis_and_postgres_tls():
    assert redis_tls_options("redis://h:6379/11") == {}
    assert redis_tls_options("rediss://h:6380/0")["ssl_cert_reqs"] == "required"
    assert "ssl_ca_data" in redis_tls_options("rediss://h/0", "-----BEGIN CERTIFICATE-----x")
    with pytest.raises(ConfigError):
        redis_tls_options("http://h")
    assert postgres_sslmode("postgresql://u:p@h/db?sslmode=verify-full") == "verify-full"
    assert postgres_sslmode("postgresql://u:p@h/db") == "prefer"


def test_json_logs_carry_the_request_id(api, merchant):
    stream = io.StringIO()
    configure_logging(level="INFO", fmt="json", stream=stream)
    try:
        api.client.post(
            "/v1/payments",
            json={"merchant_id": "acme-books", "amount": 10, "currency": "USD"},
            headers={"Idempotency-Key": "log-1", "X-Request-ID": "req-abc"},
        )
        lines = [json.loads(x) for x in stream.getvalue().splitlines()]
    finally:
        configure_logging(level="INFO", fmt="json", stream=None)
    transitions = [x for x in lines if x["msg"] == "payment transition"]
    assert transitions and all(x["request_id"] == "req-abc" for x in transitions)
    request = next(x for x in lines if x["msg"] == "request")
    assert request["route"] == "/v1/payments" and request["status"] == 201 and "duration_ms" in request
    assert all(set(x) >= {"ts", "level", "logger", "msg"} for x in lines)


def test_request_id_is_echoed(api):
    assert api.client.get("/healthz", headers={"X-Request-ID": "abc"}).headers["X-Request-ID"] == "abc"
    assert len(api.client.get("/healthz").headers["X-Request-ID"]) == 32


def test_metrics_endpoint(api, merchant):
    p = api.payment(1_000)
    api.post(f"/v1/payments/{p['id']}/void")
    api.post(f"/v1/payments/{p['id']}/void", key="v")
    api.post(f"/v1/payments/{p['id']}/void", key="v")
    text = api.get("/metrics").text
    assert 'ledger_transactions_total{type="AUTHORIZE"} 1' in text
    assert 'ledger_transactions_total{type="VOID"} 1' in text
    assert "ledger_state_conflicts_total 1" in text
    assert 'ledger_idempotent_replays_total{source="store"} 1' in text
    assert "ledger_journal_transactions 2" in text
    assert 'ledger_http_requests_total{method="POST",route="/v1/payments/{payment_id}/void",status="409"} 2' in text
    assert "# TYPE ledger_http_request_duration_seconds histogram" in text


def test_metrics_keep_every_digit():
    m = Metrics()
    m.inc("x_total", 1_234_567)
    m.set("y", 0.12345678)
    text = m.render()
    assert "x_total 1234567\n" in text and "y 0.12345678\n" in text


def test_health_and_readiness(api):
    assert api.get("/healthz").json()["status"] == "ok"
    ready = api.get("/readyz").json()
    assert ready["ready"] is True and ready["checks"]["store"] == "ok (memory)"


def test_migrations_are_numbered_and_enforce_the_invariants():
    files = discover()
    assert [m.version for m in files] == [1, 2, 3, 4, 5, 6, 7]
    core = files[0].sql
    assert "CREATE CONSTRAINT TRIGGER postings_balanced" in core and "DEFERRABLE INITIALLY DEFERRED" in core
    assert "BEFORE UPDATE OR DELETE ON postings" in core
    assert "idempotency_keys" in files[1].sql and "PRIMARY KEY (scope, key)" in files[1].sql


@pytest.fixture(autouse=True)
def _quiet_root_logger():
    yield
    logging.getLogger().setLevel(logging.INFO)
