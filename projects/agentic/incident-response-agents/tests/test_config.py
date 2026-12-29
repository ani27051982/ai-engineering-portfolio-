# Tests for settings loading, provider selection, Kafka security, Redis TLS and
# Postgres sslmode handling.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest

from incident_agents.config import (
    Settings,
    kafka_client_config,
    postgres_sslmode,
    redact_url,
    redis_uses_tls,
)


def test_defaults_without_environment():
    s = Settings.from_env({})
    assert s.llm_provider == "standin"
    assert s.redis_key_prefix == "agent:"
    assert s.kafka_topic_prefix == "ops."
    assert s.kafka_group == "ops-agents"
    assert s.topic("alert.fired") == "ops.alert.fired"
    assert s.openai_model == "gpt-4o-mini"
    assert s.anthropic_model == "claude-sonnet-5-5"


def test_provider_follows_the_key_and_models_are_configurable():
    s = Settings.from_env({"ANTHROPIC_API_KEY": "k", "ANTHROPIC_MODEL": "some-model"})
    assert s.llm_provider == "anthropic"
    assert s.anthropic_model == "some-model"
    assert Settings.from_env({"OPENAI_API_KEY": "k"}).embeddings_provider == "openai"


def test_invalid_settings_are_refused():
    with pytest.raises(ValueError, match="AUTO_APPROVE_MAX_RISK"):
        Settings.from_env({"AUTO_APPROVE_MAX_RISK": "extreme"})
    with pytest.raises(ValueError, match="INGEST_MODE"):
        Settings.from_env({"INGEST_MODE": "carrier-pigeon"})


def test_kafka_plaintext_by_default():
    conf = kafka_client_config(Settings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "localhost:9092"}))
    assert conf == {"bootstrap.servers": "localhost:9092", "security.protocol": "PLAINTEXT"}


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        (  # MSK with SCRAM on 9096
            {
                "KAFKA_SECURITY_PROTOCOL": "sasl_ssl",
                "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
                "KAFKA_SASL_USERNAME": "u",
                "KAFKA_SASL_PASSWORD": "p",
            },
            {
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "SCRAM-SHA-512",
                "sasl.username": "u",
                "sasl.password": "p",
            },
        ),
        (  # Event Hubs: PLAIN with the connection string as password
            {
                "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
                "KAFKA_SASL_USERNAME": "$ConnectionString",
                "KAFKA_SASL_PASSWORD": "Endpoint=sb://example/",
            },
            {"security.protocol": "SASL_SSL", "sasl.mechanisms": "PLAIN"},
        ),
        (  # Google Managed Kafka with OAUTHBEARER
            {"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "OAUTHBEARER"},
            {"sasl.mechanisms": "OAUTHBEARER", "sasl.oauthbearer.method": "oidc"},
        ),
    ],
)
def test_kafka_managed_service_security(env, expected):
    conf = kafka_client_config(Settings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "b:9096", **env}))
    for key, value in expected.items():
        assert conf[key] == value


def test_kafka_sasl_without_credentials_fails():
    s = Settings.from_env(
        {"KAFKA_BOOTSTRAP_SERVERS": "b:9096", "KAFKA_SECURITY_PROTOCOL": "SASL_SSL"}
    )
    with pytest.raises(ValueError, match="KAFKA_SASL_USERNAME"):
        kafka_client_config(s)
    with pytest.raises(ValueError, match="unsupported"):
        kafka_client_config(s.with_(kafka_security_protocol="TLS13"))


def test_the_age_limit_of_runs():
    assert Settings.from_env({}).max_run_age_s == 86_400
    assert Settings.from_env({"MAX_RUN_AGE_S": "3600"}).max_run_age_s == 3600
    with pytest.raises(ValueError, match="MAX_RUN_AGE_S"):
        Settings.from_env({"MAX_RUN_AGE_S": "0"})


def test_redis_tls_and_postgres_sslmode_from_urls():
    assert redis_uses_tls("rediss://cache.example:6380/0")
    assert not redis_uses_tls("redis://localhost:6379/11")
    assert (
        postgres_sslmode("postgresql://u:p@db.example:5432/agentops?sslmode=require") == "require"
    )
    assert postgres_sslmode("postgresql://u:p@localhost:5432/agentops") == "prefer"
    assert redact_url("postgresql://u:secret@h/db") == "postgresql://u:***@h/db"


def test_redis_client_gets_tls_and_the_server_ca():
    from incident_agents.coord.coordination import RedisCoordinator, make_coordinator

    pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
    s = Settings.from_env({"REDIS_URL": "rediss://:token@10.0.0.3:6378/10", "REDIS_CA_CERT": pem})
    coord = make_coordinator(s)  # no connection is made until the first command
    assert isinstance(coord, RedisCoordinator) and coord.tls
    kwargs = coord.r.connection_pool.connection_kwargs
    assert kwargs["ssl_ca_data"] == pem and kwargs["db"] == 10
    plain = RedisCoordinator.from_url("redis://localhost:6379/11", ca_cert=pem)
    assert "ssl_ca_data" not in plain.r.connection_pool.connection_kwargs
