# Author: Animesh Kumar Dubey

"""Settings for managed services: Kafka security (MSK SASL/SCRAM, Event Hubs and Managed Kafka SASL/PLAIN)
in every client config, topic creation switches, Redis over TLS (rediss:// and REDIS_CA_CERT) and the
sslmode of DATABASE_URL. Also what the Kubernetes and Compose files must say for them."""

import pytest
import yaml

from evalh.distributed.kafka_client import (ConfluentFactory, KafkaSettings, KafkaUnavailable, ensure_topics)
from evalh.distributed.memory import MemoryBus
from evalh.redis_support import RedisSettings, make_client, tls_options
from evalh.store.db import DbSettings
from evalh.store.sink import ResultsSink
from tests.conftest import ROOT

PEM = "-----BEGIN CERTIFICATE-----\nMIIBfake\n-----END CERTIFICATE-----"
MSK = {"KAFKA_BOOTSTRAP_SERVERS": "b-1.msk.example:9096,b-2.msk.example:9096",
       "KAFKA_SECURITY_PROTOCOL": "sasl_ssl", "KAFKA_SASL_MECHANISM": "scram-sha-512",
       "KAFKA_SASL_USERNAME": "llm_eval_harness", "KAFKA_SASL_PASSWORD": "s3cret-value",
       "KAFKA_REPLICATION_FACTOR": "3"}


def _client_configs(s: KafkaSettings) -> list[dict]:
    sink = ResultsSink(s, MemoryBus(), store=None)  # type: ignore[arg-type]
    return [s.producer_config("p"), s.worker_consumer_config("w"), s.reader_consumer_config("r", "g"),
            s.admin_config(), sink.consumer.config]


def test_plaintext_is_the_default_and_adds_no_sasl_settings():
    s = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "localhost:9092"})
    assert (s.security_protocol, s.replication_factor, s.create_topics) == ("PLAINTEXT", 1, True)
    for conf in _client_configs(s):
        assert conf["bootstrap.servers"] == "localhost:9092" and conf["security.protocol"] == "PLAINTEXT"
        assert not any(key.startswith(("sasl.", "ssl.")) for key in conf)


def test_msk_scram_reaches_every_producer_consumer_and_admin_client():
    s = KafkaSettings.from_env(MSK)
    assert s.replication_factor == 3
    for conf in _client_configs(s):
        assert (conf["security.protocol"], conf["sasl.mechanism"], conf["sasl.username"], conf["sasl.password"]) == (
            "SASL_SSL", "SCRAM-SHA-512", "llm_eval_harness", "s3cret-value")
    assert "s3cret-value" not in repr(s)


def test_event_hubs_and_tls_only_settings():
    eh = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "ns.servicebus.windows.net:9093",
                                 "KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "PLAIN",
                                 "KAFKA_SASL_USERNAME": "$ConnectionString",
                                 "KAFKA_SASL_PASSWORD": "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKey=x",
                                 "KAFKA_CREATE_TOPICS": "false"})
    assert eh.connection_config()["sasl.username"] == "$ConnectionString" and eh.create_topics is False
    tls = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "b-1:9094", "KAFKA_SECURITY_PROTOCOL": "SSL",
                                  "KAFKA_SSL_CA_LOCATION": "/etc/kafka/ca.pem"})
    assert tls.connection_config() == {"bootstrap.servers": "b-1:9094", "security.protocol": "SSL",
                                       "ssl.ca.location": "/etc/kafka/ca.pem"}


@pytest.mark.parametrize(("overrides", "message"), [
    ({"KAFKA_SECURITY_PROTOCOL": "TLS"}, "KAFKA_SECURITY_PROTOCOL must be one of"),
    ({"KAFKA_SASL_MECHANISM": ""}, "KAFKA_SASL_MECHANISM must be one of"),
    ({"KAFKA_SASL_MECHANISM": "OAUTHBEARER"}, "KAFKA_SASL_MECHANISM must be one of"),
    ({"KAFKA_SASL_USERNAME": ""}, "needs KAFKA_SASL_USERNAME"),
    ({"KAFKA_SASL_PASSWORD": ""}, "needs KAFKA_SASL_PASSWORD"),
    ({"KAFKA_SECURITY_PROTOCOL": "PLAINTEXT", "KAFKA_SSL_CA_LOCATION": "/ca.pem"}, "SSL or SASL_SSL"),
    ({"KAFKA_REPLICATION_FACTOR": "0"}, "KAFKA_REPLICATION_FACTOR must be at least 1"),
    ({"KAFKA_REPLICATION_FACTOR": "three"}, "KAFKA_REPLICATION_FACTOR must be an integer"),
    ({"KAFKA_CREATE_TOPICS": "maybe"}, "KAFKA_CREATE_TOPICS must be true or false"),
])
def test_invalid_settings_fail_with_the_variable_named_and_no_password(overrides, message):
    with pytest.raises(ValueError, match=message) as err:
        KafkaSettings.from_env({**MSK, **overrides})
    assert "s3cret-value" not in str(err.value)


def test_cli_reports_bad_kafka_security_as_a_usage_error(capsys):
    from evalh.cli import main

    env = {**MSK, "KAFKA_SASL_MECHANISM": "OAUTHBEARER"}
    assert main(["topics"], env=env) == 2
    err = capsys.readouterr().err
    assert "KAFKA_SASL_MECHANISM" in err and "s3cret-value" not in err


def test_librdkafka_accepts_the_sasl_ssl_configs():
    s = KafkaSettings.from_env({**MSK, "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:1"})
    f = ConfluentFactory()
    f.producer(s.producer_config("t"))
    for conf in (s.worker_consumer_config("w"), s.reader_consumer_config("r", "evalh-test")):
        f.consumer(conf).close()
    f.admin(s.admin_config())


class RecordingBus(MemoryBus):
    def __init__(self):
        super().__init__()
        self.replication: dict[str, int] = {}

    def new_topic(self, topic, num_partitions, replication_factor, config=None):
        self.replication[topic] = replication_factor
        return super().new_topic(topic, num_partitions, replication_factor, config)


def test_topics_use_the_replication_factor_or_are_only_checked():
    bus = RecordingBus()
    s = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "memory", "KAFKA_REPLICATION_FACTOR": "3"})
    assert all(line.startswith("created") for line in ensure_topics(s, bus))
    assert bus.replication == dict.fromkeys(s.topic_partitions(), 3)
    check_only = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "memory", "KAFKA_CREATE_TOPICS": "false"})
    assert all("not managed here" in line for line in ensure_topics(check_only, bus))
    with pytest.raises(KafkaUnavailable, match="evalh topics"):
        ensure_topics(check_only, MemoryBus())


def test_redis_tls_options_and_settings():
    assert tls_options("redis://localhost:6379/4") == {}
    assert tls_options("redis://localhost:6379/4", PEM) == {}
    assert tls_options("rediss://:t@cache:6380/4") == {"ssl_cert_reqs": "required"}
    assert tls_options("rediss://:t@10.0.0.3:6378/4", PEM) == {"ssl_cert_reqs": "required", "ssl_ca_data": PEM}
    assert tls_options("rediss://:t@10.0.0.3:6378/4", "/etc/redis/ca.pem") == {
        "ssl_cert_reqs": "required", "ssl_ca_certs": "/etc/redis/ca.pem"}
    with pytest.raises(ValueError, match="redis:// or rediss://"):
        RedisSettings.from_env({"REDIS_URL": "http://cache:6379/4"})


def test_rediss_url_and_ca_build_a_tls_client():
    import redis

    rs = RedisSettings.from_env({"REDIS_URL": "rediss://:token@10.0.0.3:6378/4", "REDIS_CA_CERT": PEM})
    assert rs.ca_cert == PEM and PEM not in repr(rs)
    pool = make_client(rs).connection_pool
    assert pool.connection_class is redis.SSLConnection
    assert (pool.connection_kwargs["ssl_ca_data"], pool.connection_kwargs["ssl_cert_reqs"]) == (PEM, "required")
    plain = make_client(RedisSettings.from_env({"REDIS_URL": "redis://localhost:6379/4", "REDIS_CA_CERT": PEM}))
    assert plain.connection_pool.connection_class is redis.Connection


def test_postgres_sslmode_from_the_terraform_url():
    tf = DbSettings.from_env({"DATABASE_URL": "postgresql://llm_eval_harness_app:pw@db.example:5432/"
                                              "llm_eval_harness?sslmode=require"})
    assert tf.sslmode == "require" and "pw" not in tf.describe()
    assert DbSettings.from_env({"DATABASE_URL": "postgresql://u:p@localhost:5432/eval_harness"}).sslmode == "prefer"


def documents(path):
    return [d for d in yaml.safe_load_all((ROOT / path).read_text()) if d]


@pytest.mark.parametrize("cloud", ["aws", "azure", "gcp"])
def test_cloud_overlays_require_the_api_token_and_an_allow_list(cloud):
    overlay = f"k8s/overlays/{cloud}"
    patches = documents(f"{overlay}/kustomization.yaml")[0]["patches"]
    assert {"path": "api-token-patch.yaml", "target": {"kind": "Deployment", "name": "evalh-api"}} in patches
    env = {op["value"]["name"]: op["value"] for op in documents(f"{overlay}/api-token-patch.yaml")[0]}
    assert env["EVALH_API_REQUIRE_TOKEN"]["value"] == "true"
    ref = env["EVALH_API_TOKEN"]["valueFrom"]["secretKeyRef"]
    assert ref == {"name": "evalh-secrets", "key": "EVALH_API_TOKEN"}  # not optional
    ingress = "".join(p.read_text() for p in sorted((ROOT / overlay).glob("ingress*.yaml")))
    allow = {"aws": "inbound-cidrs: REPLACE_WITH_ALLOWED_CIDRS", "azure": "REPLACE_WITH_ALLOWED_CIDRS",
             "gcp": "name: REPLACE_WITH_CLOUD_ARMOR_POLICY"}[cloud]
    assert ingress.count(allow) == (1 if cloud == "aws" else 2)  # the API and the dashboard


def test_the_worker_probes_allow_the_longest_trial():
    poll_s = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "k:9092"}).worker_consumer_config("c")[
        "max.poll.interval.ms"] / 1000
    worker = documents("k8s/base/worker.yaml")[0]["spec"]["template"]["spec"]["containers"][0]
    compose = documents("docker-compose.yml")[0]["services"]
    for command in (worker["livenessProbe"]["exec"]["command"], compose["worker-1"]["healthcheck"]["test"]):
        assert int(command[-1]) > poll_s


def test_compose_passes_the_provider_keys_to_every_evalh_service():
    for name, service in documents("docker-compose.yml")[0]["services"].items():
        if service.get("image") == "llm-eval-harness:local":
            env = service["environment"]
            assert env["ANTHROPIC_API_KEY"] == "${ANTHROPIC_API_KEY:-}", name
            assert env["OPENAI_API_KEY"] == "${OPENAI_API_KEY:-}", name


def test_the_eval_job_does_not_retry_a_verdict_or_a_crash():
    rules = documents("k8s/base/eval-job.yaml")[0]["spec"]["podFailurePolicy"]["rules"]
    assert rules[0]["onExitCodes"]["values"] == [1, 2, 4, 6]
