# Tests for settings parsing: offline defaults, providers, Kafka SASL, Redis and
# Postgres URLs, API keys.
#
# Author: Animesh Kumar Dubey

from pathlib import Path

import pytest

from sqlagent.config import ConfigError, Settings, parse_api_keys, parse_redis_url, postgres_sslmode


def test_defaults_are_offline():
    s = Settings.from_env({})
    assert s.llm_provider == "standin" and not s.model_configured
    assert s.embeddings_provider == "hashing"
    assert s.redis_prefix == "sql:" and s.topic_prefix == "sql."
    assert s.topic_query_executed == "sql.query.executed"
    assert s.topic_feedback_dlt == "sql.feedback.submitted.dlt"
    assert s.openai_model == "gpt-4o-mini" and s.anthropic_model == "claude-sonnet-5-5"
    assert s.warehouse_path == Path("var/retail.duckdb")


def test_provider_follows_the_key_and_models_are_configurable():
    s = Settings.from_env({"ANTHROPIC_API_KEY": "k", "ANTHROPIC_MODEL": "some-model"})
    assert s.llm_provider == "anthropic" and s.anthropic_model == "some-model"
    s = Settings.from_env({"OPENAI_API_KEY": "k"})
    assert s.llm_provider == "openai" and s.embeddings_provider == "openai"
    with pytest.raises(ConfigError):
        Settings.from_env({"LLM_PROVIDER": "nope"})


@pytest.mark.parametrize(
    "env",
    [
        {"MAX_REPAIRS": "9"},
        {"MAX_ROWS": "0"},
        {"STATEMENT_TIMEOUT_MS": "10"},
        {"WAREHOUSE_SCHEMA": "Ware-house"},
        {"DB_SCHEMA": "x;drop"},
        {"KAFKA_SECURITY_PROTOCOL": "TLS"},
        {"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "GSSAPI"},
    ],
)
def test_invalid_settings_are_rejected(env):
    with pytest.raises(ConfigError):
        Settings.from_env(env)


def test_kafka_sasl_ssl_for_managed_brokers():
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "ns.servicebus.windows.net:9093",
        "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
        "KAFKA_SASL_MECHANISM": "PLAIN",
        "KAFKA_SASL_USERNAME": "$ConnectionString",
        "KAFKA_SASL_PASSWORD": "secret",
    }
    conf = Settings.from_env(env).kafka_client_config()
    assert conf["security.protocol"] == "SASL_SSL"
    assert conf["sasl.mechanism"] == "PLAIN" and conf["sasl.username"] == "$ConnectionString"
    missing = Settings.from_env({**env, "KAFKA_SASL_PASSWORD": ""})
    with pytest.raises(ConfigError):
        missing.kafka_client_config()


def test_plaintext_kafka_and_missing_bootstrap():
    conf = Settings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "localhost:9092"}).kafka_client_config()
    assert conf == {"bootstrap.servers": "localhost:9092", "security.protocol": "PLAINTEXT"}
    with pytest.raises(ConfigError):
        Settings.from_env({}).kafka_client_config()


def test_redis_and_postgres_url_parsing():
    assert parse_redis_url("redis://localhost:6379/14").db == 14
    tls = parse_redis_url("rediss://:pw@cache.example:6380/0")
    assert tls.tls and tls.db == 0
    assert parse_redis_url("redis://h/3?db=5").db == 5
    for bad in ("http://x", "redis://h/abc", "redis://h/1?db=x", "redis://h:port/0", "redis://[h/0"):
        with pytest.raises(ConfigError):
            parse_redis_url(bad)
    assert postgres_sslmode("postgresql://u:p@h/db?sslmode=require") == "require"
    assert postgres_sslmode("postgresql://u:p@h/db") == "prefer"


def test_api_keys_map_to_tenants():
    assert parse_api_keys("a=West, b=*, c") == {"a": "West", "b": None, "c": None}
    assert parse_api_keys("") == {}
    assert parse_api_keys("c2VjcmV0==West") == {"c2VjcmV0=": "West"}  # a base64 key
    for bad in ("=West", "west-key=", "c2VjcmV0=="):  # a forgotten region must not open them all
        with pytest.raises(ConfigError):
            parse_api_keys(bad)
    assert Settings.from_env({"REQUIRE_API_KEYS": "true"}).require_api_keys
