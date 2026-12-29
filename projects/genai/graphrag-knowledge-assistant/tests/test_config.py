# Tests for settings parsing: offline defaults, providers, Kafka security, Redis
# URLs and Postgres sslmode.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest

from graphrag_kb.config import ConfigError, KafkaSecurity, Settings, parse_redis_url, postgres_sslmode
from graphrag_kb.events.kafka import topic_specs


def test_defaults_are_offline():
    s = Settings.from_env({})
    assert s.database_url is None and s.redis_url is None and s.kafka_bootstrap_servers is None
    assert s.llm_provider == "standin" and s.embeddings_provider == "hashing"
    assert s.redis_prefix == "kg:" and s.topic_prefix == "kg."
    assert str(s.snapshot_path) == "var/graph.json"
    assert str(s.eval_report_path) == "var/eval_report.json"
    assert Settings.from_env({"KG_EVAL_REPORT": ""}).eval_report_path is None


def test_topic_and_group_names():
    s = Settings.from_env({})
    assert s.topic_ingested == "kg.document.ingested"
    assert s.topic_ingested_dlt == "kg.document.ingested.dlt"
    assert s.topic_graph_updated == "kg.graph.updated"
    assert s.topic_graph_updated_dlt == "kg.graph.updated.dlt"
    assert (s.extract_group, s.community_group) == ("kg-extract", "kg-communities")
    assert Settings.from_env({"KAFKA_TOPIC_PREFIX": "t1."}).topic_ingested == "t1.document.ingested"


def test_provider_defaults_follow_keys():
    assert Settings.from_env({"OPENAI_API_KEY": "x"}).llm_provider == "openai"
    assert Settings.from_env({"OPENAI_API_KEY": "x"}).embeddings_provider == "openai"
    assert Settings.from_env({"ANTHROPIC_API_KEY": "x"}).llm_provider == "anthropic"
    assert Settings.from_env({"ANTHROPIC_API_KEY": "x", "LLM_PROVIDER": "standin"}).llm_provider == "standin"


def test_model_names_are_configurable():
    s = Settings.from_env({"OPENAI_MODEL": "m1", "OPENAI_EMBED_MODEL": "e1", "ANTHROPIC_MODEL": "a1"})
    assert (s.openai_model, s.openai_embed_model, s.anthropic_model) == ("m1", "e1", "a1")


@pytest.mark.parametrize(
    "env",
    [
        {"LLM_PROVIDER": "other"},
        {"EMBEDDINGS_PROVIDER": "other"},
        {"MIN_SUPPORT": "1.5"},
        {"LOCAL_MAX_HOPS": "9"},
        {"EMBEDDING_DIM": "4"},
        {"NAIVE_TOP_K": "five"},
        {"KAFKA_SECURITY_PROTOCOL": "TLS"},
        {"KAFKA_SASL_MECHANISM": "GSSAPI"},
        {"REDIS_URL": "http://localhost"},
    ],
)
def test_invalid_values_are_rejected(env):
    with pytest.raises(ConfigError):
        Settings.from_env(env)


def test_kafka_plaintext_by_default():
    s = Settings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "b:9092"})
    assert s.kafka_client_config() == {"bootstrap.servers": "b:9092", "security.protocol": "PLAINTEXT"}


def test_kafka_sasl_ssl_for_event_hubs():
    s = Settings.from_env(
        {
            "KAFKA_BOOTSTRAP_SERVERS": "ns.servicebus.windows.net:9093",
            "KAFKA_SECURITY_PROTOCOL": "sasl_ssl",
            "KAFKA_SASL_MECHANISM": "plain",
            "KAFKA_SASL_USERNAME": "$ConnectionString",
            "KAFKA_SASL_PASSWORD": "secret",
        }
    )
    conf = s.kafka_client_config()
    assert conf["security.protocol"] == "SASL_SSL" and conf["sasl.mechanism"] == "PLAIN"
    assert conf["sasl.username"] == "$ConnectionString" and conf["sasl.password"] == "secret"


def test_kafka_sasl_needs_credentials():
    with pytest.raises(ConfigError):
        KafkaSecurity("SASL_SSL", "SCRAM-SHA-512").client_config()
    with pytest.raises(ConfigError):
        KafkaSecurity("SASL_SSL", None).client_config()


def test_kafka_ssl_with_ca():
    conf = KafkaSecurity("SSL", ca_location="/etc/ca.pem").client_config()
    assert conf == {"security.protocol": "SSL", "ssl.ca.location": "/etc/ca.pem"}


def test_kafka_client_config_needs_bootstrap():
    with pytest.raises(ConfigError):
        Settings.from_env({}).kafka_client_config()


def test_redis_urls():
    plain = parse_redis_url("redis://localhost:6379/10")
    assert (plain.tls, plain.db) == (False, 10)
    tls = parse_redis_url("rediss://:key@cache.redis.cache.windows.net:6380/0")
    assert (tls.tls, tls.db) == (True, 0)
    assert parse_redis_url("redis://h:6379?db=3").db == 3


def test_postgres_sslmode():
    assert postgres_sslmode("postgresql://u:p@h/db?sslmode=require") == "require"
    assert postgres_sslmode("postgresql://u:p@h/db?sslmode=verify-full&sslrootcert=/ca.pem") == "verify-full"
    assert postgres_sslmode("postgresql://u:p@h/db") == "prefer"


def test_api_keys_are_split():
    assert Settings.from_env({"KG_API_KEYS": "a, b,,c"}).api_keys == ("a", "b", "c")


def test_topic_creation_and_redis_ca_settings():
    s = Settings.from_env({"KAFKA_CREATE_TOPICS": "false", "KAFKA_REPLICATION_FACTOR": "3", "REDIS_CA_CERT": "pem"})
    assert (s.kafka_create_topics, s.kafka_replication_factor, s.redis_ca_cert) == (False, 3, "pem")
    assert Settings.from_env({}).kafka_create_topics is True


def test_model_and_retention_settings():
    s = Settings.from_env({})
    assert s.anthropic_effort == "medium" and s.kafka_dlt_retention_days == 28 and s.kafka_model_outage_max_s == 3600
    assert Settings.from_env({"ANTHROPIC_EFFORT": ""}).anthropic_effort is None
    with pytest.raises(ConfigError, match="ANTHROPIC_EFFORT"):
        Settings.from_env({"ANTHROPIC_EFFORT": "huge"})
    seven = Settings.from_env({"KAFKA_DLT_RETENTION_DAYS": "7"})
    dlt = next(t for t in topic_specs(seven) if t.name == seven.topic_ingested_dlt)
    assert dlt.config["retention.ms"] == str(7 * 24 * 3600 * 1000)
