# Author: Animesh Kumar Dubey

"""Settings for managed services: Kafka security (MSK SCRAM, Event Hubs, Managed Kafka),
Redis over TLS (rediss:// and REDIS_CA_CERT) and the sslmode of DATABASE_URL."""

from __future__ import annotations

import pytest

from app.config import ConfigError, KafkaSecurity, Settings, postgres_sslmode, redis_tls_options
from app.events import kafka as kafka_clients
from app.router_store import RedisRouterStore
from tests.conftest import MODEL_NAME

SECURITY_ENV = ("KAFKA_SECURITY_PROTOCOL", "KAFKA_SASL_MECHANISM", "KAFKA_SASL_USERNAME",
                "KAFKA_SASL_PASSWORD", "KAFKA_SSL_CA_LOCATION", "KAFKA_REPLICATION_FACTOR",
                "KAFKA_CREATE_TOPICS", "REDIS_CA_CERT")
PEM = "-----BEGIN CERTIFICATE-----\nMIIBfake\n-----END CERTIFICATE-----"


@pytest.fixture(autouse=True)
def _clean_security_env(monkeypatch):
    for name in SECURITY_ENV:
        monkeypatch.delenv(name, raising=False)


def _all_client_configs(settings: Settings) -> list[dict]:
    return [kafka_clients.producer_config(settings, "gateway"),
            kafka_clients.producer_config(settings, "log-consumer"),
            kafka_clients.consumer_config(settings),
            kafka_clients.admin_config(settings)]


def test_kafka_defaults_to_plaintext_without_sasl(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    s = Settings.from_env()
    assert (s.kafka_security.protocol, s.kafka_replication_factor, s.kafka_create_topics) == (
        "PLAINTEXT", 1, False)
    for conf in _all_client_configs(s):
        assert conf["bootstrap.servers"] == "kafka:9092"
        assert conf["security.protocol"] == "PLAINTEXT"
        assert not any(key.startswith("sasl.") for key in conf)


def test_msk_scram_settings_reach_every_client(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "b-1.msk.example:9096,b-2.msk.example:9096")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "sasl_ssl")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "scram-sha-512")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "model_serving_canary_shadow")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "s3cret-value")
    monkeypatch.setenv("KAFKA_REPLICATION_FACTOR", "3")
    monkeypatch.setenv("KAFKA_CREATE_TOPICS", "true")
    s = Settings.from_env()
    assert (s.kafka_replication_factor, s.kafka_create_topics) == (3, True)
    for conf in _all_client_configs(s):
        assert {k: conf[k] for k in ("security.protocol", "sasl.mechanism", "sasl.username",
                                      "sasl.password")} == {
            "security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-512",
            "sasl.username": "model_serving_canary_shadow", "sasl.password": "s3cret-value"}
    assert "s3cret-value" not in repr(s)
    assert "s3cret-value" not in repr(s.kafka_security)


def test_event_hubs_plain_with_connection_string():
    sec = KafkaSecurity(protocol="SASL_SSL", sasl_mechanism="PLAIN",
                        sasl_username="$ConnectionString",
                        sasl_password="Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKey=x")
    conf = sec.client_config()
    assert conf["sasl.username"] == "$ConnectionString"
    assert conf["sasl.password"].startswith("Endpoint=sb://")
    assert "ssl.ca.location" not in conf


def test_tls_only_listener_with_a_ca_file():
    conf = KafkaSecurity(protocol="SSL", ssl_ca_location="/etc/kafka/ca.pem").client_config()
    assert conf == {"security.protocol": "SSL", "ssl.ca.location": "/etc/kafka/ca.pem"}


@pytest.mark.parametrize(("security", "message"), [
    (KafkaSecurity(protocol="TLS"), "KAFKA_SECURITY_PROTOCOL must be one of"),
    (KafkaSecurity(protocol="SASL_SSL"), "KAFKA_SASL_MECHANISM must be one of"),
    (KafkaSecurity(protocol="SASL_SSL", sasl_mechanism="OAUTHBEARER", sasl_username="u",
                   sasl_password="p"), "KAFKA_SASL_MECHANISM must be one of"),
    (KafkaSecurity(protocol="SASL_SSL", sasl_mechanism="SCRAM-SHA-512", sasl_password="p"),
     "needs KAFKA_SASL_USERNAME"),
    (KafkaSecurity(protocol="SASL_PLAINTEXT", sasl_mechanism="PLAIN", sasl_username="u"),
     "needs KAFKA_SASL_PASSWORD"),
    (KafkaSecurity(protocol="PLAINTEXT", ssl_ca_location="/ca.pem"), "SSL or SASL_SSL"),
])
def test_invalid_kafka_security_is_rejected_with_a_clear_error(security, message):
    with pytest.raises(ConfigError, match=message):
        security.validate()


def test_invalid_kafka_settings_fail_at_startup(monkeypatch):
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "never-printed")
    with pytest.raises(ConfigError, match="needs KAFKA_SASL_USERNAME") as err:
        Settings.from_env()
    assert "never-printed" not in str(err.value)
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "user")
    monkeypatch.setenv("KAFKA_REPLICATION_FACTOR", "0")
    with pytest.raises(ConfigError, match="KAFKA_REPLICATION_FACTOR"):
        Settings.from_env()
    monkeypatch.setenv("KAFKA_REPLICATION_FACTOR", "three")
    with pytest.raises(ConfigError, match="must be an integer"):
        Settings.from_env()


def test_librdkafka_accepts_the_sasl_ssl_config():
    """Building real clients checks every property name and value against librdkafka
    (no broker is contacted before the first call)."""
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient

    s = Settings(kafka_bootstrap_servers="127.0.0.1:1",
                 kafka_security=KafkaSecurity(protocol="SASL_SSL",
                                              sasl_mechanism="SCRAM-SHA-512",
                                              sasl_username="u", sasl_password="p"))
    Producer(kafka_clients.producer_config(s, "gateway"))
    Consumer(kafka_clients.consumer_config(s)).close()
    AdminClient(kafka_clients.admin_config(s))


def test_ensure_topics_uses_the_replication_factor(monkeypatch):
    import confluent_kafka.admin as admin_module

    seen: dict = {}

    class FakeFuture:
        def result(self, timeout=None):
            return None

    class FakeAdmin:
        def __init__(self, conf):
            seen["conf"] = conf

        def create_topics(self, topics, **_kwargs):
            seen["topics"] = topics
            return {t.topic: FakeFuture() for t in topics}

    monkeypatch.setattr(admin_module, "AdminClient", FakeAdmin)
    s = Settings(kafka_bootstrap_servers="b-1:9096", kafka_replication_factor=3,
                 kafka_security=KafkaSecurity(protocol="SASL_SSL", sasl_mechanism="PLAIN",
                                              sasl_username="u", sasl_password="p"))
    created = kafka_clients.ensure_topics(s)
    assert created == [s.topic_predictions, s.topic_predictions_dlq, s.topic_releases]
    assert {t.replication_factor for t in seen["topics"]} == {3}
    assert seen["conf"]["security.protocol"] == "SASL_SSL"
    assert seen["conf"]["sasl.mechanism"] == "PLAIN"


def test_redis_tls_options():
    assert redis_tls_options("redis://cache:6379/3") == {}
    assert redis_tls_options("redis://cache:6379/3", ca_cert=PEM) == {}
    assert redis_tls_options("rediss://:token@cache:6380/3") == {"ssl_cert_reqs": "required"}
    assert redis_tls_options("rediss://:token@10.0.0.3:6378/3", ca_cert=PEM) == {
        "ssl_cert_reqs": "required", "ssl_ca_data": PEM}
    assert redis_tls_options("rediss://:token@10.0.0.3:6378/3", ca_cert="/etc/redis/ca.pem") == {
        "ssl_cert_reqs": "required", "ssl_ca_certs": "/etc/redis/ca.pem"}
    with pytest.raises(ConfigError, match="redis:// or rediss://"):
        redis_tls_options("http://cache:6379/3")


def test_rediss_url_and_ca_from_env_build_tls_clients(monkeypatch, registry):
    import redis

    monkeypatch.setenv("REDIS_URL", "rediss://:token@10.0.0.3:6378/3")
    monkeypatch.setenv("REDIS_CA_CERT", PEM)
    s = Settings.from_env()
    assert s.redis_ca_cert == PEM and PEM not in repr(s)
    store = RedisRouterStore.from_url(s.redis_url, registry, MODEL_NAME,
                                      ca_cert=s.redis_ca_cert, listen=False)
    pool = store.client.connection_pool
    assert pool.connection_class is redis.SSLConnection
    assert pool.connection_kwargs["ssl_ca_data"] == PEM
    assert pool.connection_kwargs["ssl_cert_reqs"] == "required"
    assert store._pubsub_client.connection_pool.connection_class is redis.SSLConnection
    monkeypatch.setenv("REDIS_URL", "memcached://cache:11211")
    with pytest.raises(ConfigError):
        Settings.from_env()


def test_postgres_sslmode_from_the_terraform_url():
    assert postgres_sslmode("postgresql://app:pw@db.example:5432/model_serving_canary_shadow"
                            "?sslmode=require") == "require"
    assert postgres_sslmode("postgresql://app:pw@db:5432/db?sslmode=verify-full"
                            "&sslrootcert=/ca.pem") == "verify-full"
    assert postgres_sslmode("postgresql://portfolio:portfolio@localhost:5432/model_serving") == (
        "prefer")
