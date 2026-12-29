# Author: Animesh Kumar Dubey

"""Managed service settings: Kafka security (MSK SASL/SCRAM, Event Hubs and Managed Kafka
SASL/PLAIN, TLS), the replication factor, Redis over TLS (rediss://) and sslmode in
DATABASE_URL. No broker, Redis or Postgres needed."""

import pytest

from docqa.cache import RedisCache, build_cache
from docqa.cli import main
from docqa.config import KafkaSecurity, Settings, postgres_sslmode, redis_tls_options
from docqa.events.kafka import (
    admin_config,
    consumer_config,
    ensure_topics,
    missing_topics,
    producer_config,
    topic_specs,
)

KAFKA_VARS = ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_SECURITY_PROTOCOL", "KAFKA_SASL_MECHANISM",
              "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD", "KAFKA_SSL_CA_LOCATION",
              "KAFKA_REPLICATION_FACTOR", "KAFKA_CREATE_TOPICS", "KAFKA_COMPRESSION", "REDIS_URL",
              "REDIS_CA_CERT")
PASSWORD = "not-a-real-password"
MSK = {"KAFKA_BOOTSTRAP_SERVERS": "b-1.example.kafka.region.amazonaws.com:9096",
       "KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
       "KAFKA_SASL_USERNAME": "doc_qa_citations", "KAFKA_SASL_PASSWORD": PASSWORD}
PEM = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"


@pytest.fixture
def env(monkeypatch):
    for name in KAFKA_VARS:
        monkeypatch.delenv(name, raising=False)

    def set_env(**values):
        for name, value in values.items():
            monkeypatch.setenv(name, value)
        return Settings.from_env()

    return set_env


def all_client_configs(settings):
    return [producer_config(settings, "api"), producer_config(settings, "analytics"),
            consumer_config(settings, settings.ingest_group_id, "worker"),
            admin_config(settings)]


def test_defaults_stay_plaintext_with_one_replica(env):
    settings = env(KAFKA_BOOTSTRAP_SERVERS="localhost:9092", REDIS_URL="redis://localhost:6379/0")
    assert settings.kafka_security == KafkaSecurity()
    assert settings.kafka_replication_factor == 1
    assert settings.kafka_create_topics is True
    for conf in all_client_configs(settings):
        assert conf["bootstrap.servers"] == "localhost:9092"
        assert conf["security.protocol"] == "PLAINTEXT"
        assert not any(key.startswith("sasl.") for key in conf)


def test_msk_scram_reaches_every_client(env):
    settings = env(**MSK, KAFKA_REPLICATION_FACTOR="3")
    assert settings.kafka_replication_factor == 3
    for conf in all_client_configs(settings):
        assert conf["security.protocol"] == "SASL_SSL"
        assert conf["sasl.mechanism"] == "SCRAM-SHA-512"
        assert conf["sasl.username"] == "doc_qa_citations"
        assert conf["sasl.password"] == PASSWORD


def test_password_is_not_in_repr(env):
    settings = env(**MSK, REDIS_URL="rediss://:secret-token@cache:6380/0", REDIS_CA_CERT=PEM)
    assert PASSWORD not in repr(settings)
    assert PASSWORD not in repr(settings.kafka_security)
    assert "BEGIN CERTIFICATE" not in repr(settings)


def test_event_hubs_plain_and_ca_location(env):
    settings = env(KAFKA_BOOTSTRAP_SERVERS="ns.servicebus.windows.net:9093",
                   KAFKA_SECURITY_PROTOCOL="sasl_ssl", KAFKA_SASL_MECHANISM="plain",
                   KAFKA_SASL_USERNAME="$ConnectionString",
                   KAFKA_SASL_PASSWORD="Endpoint=sb://ns.servicebus.windows.net/;x",
                   KAFKA_SSL_CA_LOCATION="/etc/ssl/certs/ca-certificates.crt")
    conf = consumer_config(settings, "g", "worker")
    assert conf["security.protocol"] == "SASL_SSL"
    assert conf["sasl.mechanism"] == "PLAIN"
    assert conf["sasl.username"] == "$ConnectionString"
    assert conf["ssl.ca.location"] == "/etc/ssl/certs/ca-certificates.crt"


def test_ssl_without_sasl(env):
    settings = env(KAFKA_BOOTSTRAP_SERVERS="b-1:9094", KAFKA_SECURITY_PROTOCOL="SSL")
    conf = producer_config(settings, "worker")
    assert conf["security.protocol"] == "SSL"
    assert not any(key.startswith("sasl.") for key in conf)


@pytest.mark.parametrize("values, message", [
    ({"KAFKA_SECURITY_PROTOCOL": "TLS"}, "KAFKA_SECURITY_PROTOCOL"),
    ({"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "OAUTHBEARER",
      "KAFKA_SASL_USERNAME": "u", "KAFKA_SASL_PASSWORD": PASSWORD}, "KAFKA_SASL_MECHANISM"),
    ({"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "PLAIN",
      "KAFKA_SASL_USERNAME": "u"}, "KAFKA_SASL_PASSWORD"),
    ({"KAFKA_SECURITY_PROTOCOL": "PLAINTEXT", "KAFKA_SSL_CA_LOCATION": "/ca.pem"},
     "KAFKA_SSL_CA_LOCATION"),
    ({"KAFKA_REPLICATION_FACTOR": "0"}, "KAFKA_REPLICATION_FACTOR"),
    ({"KAFKA_REPLICATION_FACTOR": "three"}, "KAFKA_REPLICATION_FACTOR"),
    ({"KAFKA_COMPRESSION": "brotli"}, "KAFKA_COMPRESSION"),
    ({"REDIS_URL": "http://cache:6379"}, "REDIS_URL"),
])
def test_bad_settings_fail_at_startup(env, values, message):
    with pytest.raises(ValueError, match=message) as info:
        env(KAFKA_BOOTSTRAP_SERVERS="localhost:9092", **values)
    assert PASSWORD not in str(info.value)


def test_cli_reports_bad_settings_with_exit_code_2(env, monkeypatch, capsys):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "OAUTHBEARER")
    assert main(["topics"]) == 2
    assert "KAFKA_SASL_MECHANISM" in capsys.readouterr().err


def test_librdkafka_accepts_the_configs(env):
    confluent_kafka = pytest.importorskip("confluent_kafka")
    from confluent_kafka.admin import AdminClient

    settings = env(**MSK)
    confluent_kafka.Producer({**producer_config(settings, "api"), "log_level": 0}).flush(0)
    confluent_kafka.Consumer({**consumer_config(settings, "g", "worker"),
                              "log_level": 0}).close()
    AdminClient({**admin_config(settings), "log_level": 0})


class FakeFuture:
    def result(self, timeout=None):
        return None


class FakeAdmin:
    def __init__(self, existing=()):
        self.created = []
        self.existing = set(existing)

    def create_topics(self, topics, **_):
        self.created.extend(topics)
        return {t.topic: FakeFuture() for t in topics}

    def list_topics(self, timeout=None):
        return type("Metadata", (), {"topics": {name: object() for name in self.existing}})()


def test_ensure_topics_uses_the_replication_factor(env):
    pytest.importorskip("confluent_kafka")
    settings = env(**MSK, KAFKA_REPLICATION_FACTOR="3")
    admin = FakeAdmin()
    created = ensure_topics(settings, admin=admin)
    assert sorted(created) == sorted(s.name for s in topic_specs(settings))
    assert {t.replication_factor for t in admin.created} == {3}


def test_missing_topics_only_reads_metadata(env):
    settings = env(**MSK)
    names = [s.name for s in topic_specs(settings)]
    assert missing_topics(settings, admin=FakeAdmin(existing=names[:2])) == names[2:]


def test_redis_tls_options():
    assert redis_tls_options("redis://localhost:6379/0", PEM) == {}
    assert redis_tls_options("rediss://cache:6380/0") == {"ssl_cert_reqs": "required"}
    assert redis_tls_options("rediss://cache:6380/0", PEM)["ssl_ca_data"] == PEM
    assert redis_tls_options("rediss://cache:6380/0", "/etc/redis/ca.pem")["ssl_ca_certs"] \
        == "/etc/redis/ca.pem"


def test_rediss_url_builds_a_tls_client(env):
    pytest.importorskip("redis")
    import redis

    settings = env(REDIS_URL="rediss://:token@cache.example:6380/0", REDIS_CA_CERT=PEM)
    cache = build_cache(settings)
    pool = cache.client.connection_pool
    assert pool.connection_class is redis.SSLConnection
    assert pool.connection_kwargs["ssl_ca_data"] == PEM
    assert pool.connection_kwargs["ssl_cert_reqs"] == "required"
    plain = RedisCache.from_url("redis://localhost:6379/5")
    assert plain.client.connection_pool.connection_class is redis.Connection


def test_postgres_sslmode():
    assert postgres_sslmode("postgresql://u:p@db:5432/doc_qa_citations?sslmode=require") \
        == "require"
    assert postgres_sslmode("postgresql://u:p@localhost:5432/docqa") == "prefer"


@pytest.mark.parametrize("compression", ["gzip", "none"])
def test_compression_setting_reaches_every_producer(env, compression):
    # Event Hubs accepts nothing else; the azure overlay sets gzip.
    settings = env(**MSK, KAFKA_COMPRESSION=compression)
    for role in ("api", "worker", "analytics"):
        assert producer_config(settings, role)["compression.type"] == compression
