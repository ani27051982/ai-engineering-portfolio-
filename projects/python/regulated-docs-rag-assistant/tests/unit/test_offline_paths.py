# Unit tests for the failure and fallback paths that the happy-path tests leave out: Redis errors
# on every cache operation, the Redis client factory, embedding provider errors, the log
# formatters, settings validation, the Kafka helpers (topic creation, publisher and relay loop,
# consumer errors) and the assistant's store resync, embedding cache and generator refusal.
#
# Author: Animesh Kumar Dubey

import io
import json
import logging
import ssl

import httpx
import numpy as np
import pytest

from regrag import logs
from regrag.assistant import Assistant, AssistantError
from regrag.cache import Cache, open_cache
from regrag.config import ConfigError, KafkaSettings, load_settings
from regrag.embeddings import EmbeddingError, HashingEmbedder, OpenAIEmbedder, VoyageEmbedder, build_embedder
from regrag.events import (
    Heartbeat,
    KafkaPublisher,
    OutboxRelay,
    PublishError,
    StatsConsumer,
    answer_event,
    ensure_topics,
)
from regrag.generate import Generated
from regrag.store import MemoryStore

from ..conftest import offline_settings
from .test_cache_and_metrics import FakeRedis
from .test_events import FakeConsumer, FakeMsg, FakeProducer, _audit

# ---- Redis cache ----------------------------------------------------------------------------


def test_every_cache_operation_fails_open():
    c = Cache(FakeRedis(fail=True))
    c.put_answer("k", {"a": 1})
    assert c.get_embedding("e", "q", 4) is None
    c.put_embedding("e", "q", np.zeros(4, dtype=np.float32))
    assert c.stats["errors"] == 3
    assert c.allow("ip", 0, 60) == (True, 0)  # no limit configured: Redis is not even asked
    assert c.describe() == {"redis": True, "prefix": "regrag:", "answer_ttl_s": 300, **c.stats}


def test_open_cache_builds_a_client_from_the_url(monkeypatch):
    import redis

    seen = {}

    def from_url(url, **kwargs):
        seen["url"], seen["kwargs"] = url, kwargs
        return FakeRedis()

    monkeypatch.setattr(redis.Redis, "from_url", staticmethod(from_url))
    assert open_cache(offline_settings()) is None
    c = open_cache(offline_settings(redis_url="redis://cache:6379/2", redis_prefix="p:", cache_answer_ttl_s=7))
    assert isinstance(c, Cache) and c.prefix == "p:" and c.answer_ttl_s == 7
    assert seen["kwargs"] == {"socket_timeout": 0.25, "socket_connect_timeout": 0.5}
    open_cache(offline_settings(redis_url="rediss://cache:6380/0", redis_ca_cert="/etc/ca.pem"))
    assert seen["kwargs"]["ssl_cert_reqs"] == ssl.CERT_REQUIRED and seen["kwargs"]["ssl_ca_certs"] == "/etc/ca.pem"
    pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"  # the text itself, not a path
    open_cache(offline_settings(redis_url="rediss://cache:6380/0", redis_ca_cert=pem))
    assert seen["kwargs"]["ssl_ca_data"] == pem and "ssl_ca_certs" not in seen["kwargs"]
    open_cache(offline_settings(redis_url="rediss://cache:6380/0"))
    assert "ssl_ca_certs" not in seen["kwargs"]


# ---- embedding providers ----------------------------------------------------------------------


def _mock(handler):
    return httpx.MockTransport(handler)


@pytest.mark.parametrize("cls", [OpenAIEmbedder, VoyageEmbedder])
def test_embedder_errors(cls):
    def down(_r):
        raise httpx.ConnectError("down")

    cases = [
        (down, "request failed: ConnectError"),
        (lambda r: httpx.Response(503, json={}), "HTTP 503"),
        (lambda r: httpx.Response(200, json={"nope": []}), "malformed"),
        (lambda r: httpx.Response(200, json={"data": [{"index": 0, "embedding": [1, 0]}]}), "expected 1 vectors"),
    ]
    for handler, message in cases:
        e = cls("k", "m", "https://e.test/v1", dim=4, transport=_mock(handler))
        with pytest.raises(EmbeddingError, match=message):
            e.embed(["a"])
    e = cls("k", "m", "https://e.test/v1", dim=4, transport=_mock(lambda r: pytest.fail("no request expected")))
    assert e.embed([]).shape == (0, 4)


def test_voyage_embedder_sends_the_input_type():
    seen = []

    def handler(r):
        seen.append(json.loads(r.content))
        return httpx.Response(200, json={"data": [{"index": 0, "embedding": [3, 4]}]})

    v = VoyageEmbedder("k", "voyage-3.5-lite", "https://v.test/v1", dim=2, transport=_mock(handler))
    assert np.allclose(v.embed(["q"], input_type="query"), [[0.6, 0.8]])
    assert seen[0]["input_type"] == "query" and v.name == "voyage:voyage-3.5-lite:2"


def test_build_embedder_for_each_provider():
    s = offline_settings()
    assert HashingEmbedder(8).embed([]).shape == (0, 8)
    openai = build_embedder(s.with_(embedder="openai", openai_api_key="k", embedding_dim=16))
    assert isinstance(openai, OpenAIEmbedder) and openai.name == "openai:text-embedding-3-small:16"
    voyage = build_embedder(s.with_(embedder="voyage", voyage_api_key="k", embedding_dim=512))
    assert isinstance(voyage, VoyageEmbedder) and voyage.dim == 512
    with pytest.raises(EmbeddingError, match="VOYAGE_API_KEY"):
        build_embedder(s.with_(embedder="voyage"))


# ---- logging ---------------------------------------------------------------------------------


def _record(**extra):
    r = logging.LogRecord("regrag.test", logging.ERROR, __file__, 1, "hello %s", ("world",), None)
    for k, v in extra.items():
        setattr(r, k, v)
    return r


def test_json_formatter_adds_request_id_fields_and_exception():
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        exc_info = sys.exc_info()
    r = _record(request_id="rid-1", fields={"k": 1})
    r.exc_info = exc_info
    out = json.loads(logs.JsonFormatter().format(r))
    assert out["msg"] == "hello world" and out["request_id"] == "rid-1" and out["k"] == 1
    assert "ValueError: boom" in out["exc"] and out["ts"].endswith("Z")
    token = logs.request_id_var.set("from-context")
    try:
        assert json.loads(logs.JsonFormatter().format(_record()))["request_id"] == "from-context"
    finally:
        logs.request_id_var.reset(token)


def test_text_formatter_and_configure(monkeypatch):
    assert logs.TextFormatter().format(_record(fields={"a": 1, "b": "x"})) == \
        "ERROR   regrag.test: hello world a=1 b=x"
    assert logs.TextFormatter().format(_record()) == "ERROR   regrag.test: hello world"
    stream = io.StringIO()
    monkeypatch.setattr("sys.stderr", stream)
    root = logging.getLogger()
    before_level, before_handlers = root.level, list(root.handlers)
    try:
        logs.configure("INFO", "text", force=True)
        mine = [h for h in root.handlers if getattr(h, "_regrag", False)]
        assert len(mine) == 1 and isinstance(mine[0].formatter, logs.TextFormatter)
        logs.configure("DEBUG", "json")  # already configured: only the level changes
        assert root.level == logging.DEBUG and [h for h in root.handlers if getattr(h, "_regrag", False)] == mine
        logger = logging.getLogger("regrag.logtest")
        logger.setLevel(logging.INFO)
        logs.log(logger, logging.INFO, "event", n=3)
        assert "INFO    regrag.logtest: event n=3" in stream.getvalue()
    finally:
        for h in list(root.handlers):
            if h not in before_handlers:
                root.removeHandler(h)
        root.setLevel(before_level)


# ---- settings --------------------------------------------------------------------------------


@pytest.fixture
def clean_env(monkeypatch):
    for name in ("DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS", "OPENAI_API_KEY", "ANTHROPIC_API_KEY",
                 "VOYAGE_API_KEY", "LLM_PROVIDER", "EMBEDDINGS_PROVIDER", "EMBEDDING_DIM", "SEARCH_BACKEND"):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


@pytest.mark.parametrize("env, message", [
    ({"BM25_K1": "high"}, "BM25_K1 must be a number"),
    ({"SEARCH_BACKEND": "sqlite"}, "SEARCH_BACKEND must be one of"),
    ({"LLM_PROVIDER": "local"}, "GENERATOR must be one of"),
    ({"EMBEDDINGS_PROVIDER": "word2vec"}, "EMBEDDINGS_PROVIDER must be one of"),
    ({"CITATION_SUPPORT": "0"}, "CITATION_SUPPORT"),
    ({"CHUNK_MAX_WORDS": "5"}, "CHUNK_MAX_WORDS"),
    ({"EMBEDDING_DIM": "4"}, "EMBEDDING_DIM"),
    ({"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "KERBEROS"}, "KAFKA_SASL_MECHANISM"),
    ({"KAFKA_REPLICATION_FACTOR": "0"}, "KAFKA_REPLICATION_FACTOR"),
    ({"KAFKA_MAX_ATTEMPTS": "0"}, "KAFKA_MAX_ATTEMPTS"),
    ({"KAFKA_COMPRESSION": "zip"}, "KAFKA_COMPRESSION"),
    ({"ANSWER_TOP_N": "0"}, "ANSWER_TOP_N must be between 1 and 5"),
    ({"ANSWER_TOP_N": "6"}, "ANSWER_TOP_N must be between 1 and 5"),
    ({"RRF_K": "0"}, "RRF_K"),
    ({"RETRIEVAL_CANDIDATES": "-1"}, "RETRIEVAL_CANDIDATES"),
    ({"CHUNK_OVERLAP_SENTENCES": "-1"}, "CHUNK_OVERLAP_SENTENCES"),
    ({"ASK_RATE_WINDOW_S": "0"}, "ASK_RATE_WINDOW_S"),
    ({"LLM_PROVIDER": "anthropic"}, "LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY"),
    ({"EMBEDDINGS_PROVIDER": "voyage"}, "EMBEDDINGS_PROVIDER=voyage needs VOYAGE_API_KEY"),
    ({"EMBEDDINGS_PROVIDER": "voyage", "VOYAGE_API_KEY": "k", "EMBEDDING_DIM": "384"},
     "EMBEDDING_DIM must be one of 256, 512, 1024, 2048"),
    ({"EMBEDDINGS_PROVIDER": "voyage", "VOYAGE_API_KEY": "k", "DATABASE_URL": "postgresql://db/x"},
     "voyage works only in memory"),
])
def test_more_invalid_settings(clean_env, env, message):
    for k, v in env.items():
        clean_env.setenv(k, v)
    with pytest.raises(ConfigError, match=message):
        load_settings()


def test_voyage_defaults_to_a_size_it_offers(clean_env):
    clean_env.setenv("EMBEDDINGS_PROVIDER", "voyage")
    clean_env.setenv("VOYAGE_API_KEY", "k")
    assert load_settings().embedding_dim == 512


def test_openai_key_alone_selects_the_openai_generator(clean_env):
    clean_env.setenv("OPENAI_API_KEY", "sk-x")
    clean_env.setenv("CITATION_CHECK", "")  # empty means the default
    s = load_settings()
    assert s.generator == "openai" and s.citation_check is True


# ---- Kafka helpers ----------------------------------------------------------------------------


class Future:
    def __init__(self, exc=None):
        self.exc = exc

    def result(self):
        if self.exc:
            raise self.exc


class Admin:
    def __init__(self, failures):
        self.failures = failures

    def list_topics(self, timeout=None):
        return type("Meta", (), {"topics": {}})()

    def create_topics(self, topics):
        self.wanted = {t.topic: t for t in topics}
        return {t.topic: Future(self.failures.get(t.topic)) for t in topics}


def test_ensure_topics_tolerates_a_race_but_not_other_errors():
    k = KafkaSettings(bootstrap_servers="b:9092")
    created = ensure_topics(k, Admin({k.answers_dlt: RuntimeError("TOPIC_ALREADY_EXISTS")}))
    assert created == [k.answers_topic, k.corpus_topic]
    with pytest.raises(RuntimeError, match="NOT_CONTROLLER"):
        ensure_topics(k, Admin({k.corpus_topic: RuntimeError("NOT_CONTROLLER")}))


def test_the_dead_letter_topic_has_one_partition_and_a_longer_retention():
    k, admin = KafkaSettings(bootstrap_servers="b:9092"), Admin({})
    ensure_topics(k, admin)
    day = 24 * 3600 * 1000
    shape = {name: (t.num_partitions, int(t.config["retention.ms"]) // day) for name, t in admin.wanted.items()}
    assert shape == {k.answers_topic: (3, 14), k.answers_dlt: (1, 28), k.corpus_topic: (3, 14)}


def test_publisher_builds_its_producer_and_reports_stuck_records(monkeypatch):
    import confluent_kafka

    made = []

    class Producer(FakeProducer):
        def __init__(self, conf):
            super().__init__(stuck=2)
            made.append(conf)

    monkeypatch.setattr(confluent_kafka, "Producer", Producer)
    k = KafkaSettings(bootstrap_servers="b:9092", publish_timeout_s=0.5)
    p = KafkaPublisher(k)
    assert made[0]["acks"] == "all" and made[0]["bootstrap.servers"] == "b:9092"
    with pytest.raises(PublishError, match="2 records not delivered within 0.5s"):
        p.publish([answer_event(k.answers_topic, _audit())])
    p.close()


def test_relay_loop_logs_failures_and_keeps_rows(monkeypatch, tmp_path):
    store = MemoryStore(keep_outbox=True)
    store.record_answer({"request_id": "a" * 32}, answer_event("t", _audit()))
    relay = OutboxRelay(store, KafkaPublisher(KafkaSettings(), producer=FakeProducer(fail="broker down")))
    sleeps = []
    monkeypatch.setattr("regrag.events.time.sleep", sleeps.append)
    checks = iter([False, False, True])
    relay.run(0.25, lambda: next(checks), Heartbeat(str(tmp_path / "hb"), every_s=60))
    assert sleeps == [0.25, 0.25] and store.outbox_pending() == 1 and relay.published == 0
    assert (tmp_path / "hb").exists()
    with pytest.raises(PublishError, match="delivery failed: broker down"):
        relay.run_once()


def test_dead_letter_that_is_not_delivered_raises():
    k = KafkaSettings(bootstrap_servers="b:9092")
    c = StatsConsumer(k, MemoryStore(), consumer=FakeConsumer([]), dlt_producer=FakeProducer(stuck=1))
    with pytest.raises(PublishError, match="dead-letter record not delivered"):
        c.handle(FakeMsg(b"not json"))


def test_consumer_skips_error_records(monkeypatch):
    class ErrMsg(FakeMsg):
        def error(self):
            return "broker transport failure"

    payload = answer_event("t", _audit())[2]
    consumer = FakeConsumer([ErrMsg(payload, 0), FakeMsg(payload, 1)])
    stats = StatsConsumer(KafkaSettings(bootstrap_servers="b"), MemoryStore(), consumer=consumer,
                          dlt_producer=FakeProducer()).run(max_records=1)
    assert stats["consumed"] == 1 and stats["applied"] == 1 and consumer.commits == [1] and consumer.closed


# ---- assistant ---------------------------------------------------------------------------------


def test_bootstrap_reembeds_vectors_from_another_embedder():
    store = MemoryStore()
    first = Assistant(offline_settings(), store=store)
    first.ingest_folder()
    other = Assistant(offline_settings(embedding_dim=64), store=store)
    other.bootstrap(auto_ingest=False)
    _, vectors, embedder = store.load_documents()
    assert embedder == "hashing-stand-in-64" and len(next(iter(vectors.values()))) == 64
    assert other.health()["documents"] == 9


def test_bootstrap_without_documents_and_without_auto_ingest_stays_empty():
    a = Assistant(offline_settings(), store=MemoryStore())
    a.bootstrap(auto_ingest=False)
    assert a.docs == [] and a.ready() == (False, {"index": False, "store": True})


def test_sync_ignores_store_errors_and_foreign_vectors():
    store = MemoryStore()
    a = Assistant(offline_settings(), store=store)
    a.ingest_folder()
    store._revision += 1
    store._embedder = "someone-else"
    assert a.sync(force=True) is False

    def broken():
        raise ConnectionError("db down")

    store.corpus_revision = broken
    assert a.sync(force=True) is False and len(a.docs) == 9


def test_ingest_folder_reports_a_bad_document(tmp_path):
    (tmp_path / "bad.md").write_text("no front matter", encoding="utf-8")
    a = Assistant(offline_settings(), store=MemoryStore())
    with pytest.raises(AssistantError, match="cannot load the corpus"):
        a.ingest_folder(tmp_path)


def test_query_embeddings_come_from_the_cache_and_ready_reports_redis():
    cache = Cache(FakeRedis())
    a = Assistant(offline_settings(), store=MemoryStore(), cache=cache)
    a.ingest_folder()
    first = a.search("chargeback time limit", 3, "dense")
    second = a.search("chargeback time limit", 3, "dense")
    assert cache.stats["embedding_misses"] == 1 and cache.stats["embedding_hits"] == 1
    assert [r["chunk_id"] for r in first["results"]] == [r["chunk_id"] for r in second["results"]]
    assert a.ready() == (True, {"index": True, "store": True, "redis": True})
    cache.client.fail = True
    # a lost cache is reported, but the API still answers without it
    assert a.ready() == (True, {"index": True, "store": True, "redis": False})


def test_search_validates_mode_and_k(assistant):
    with pytest.raises(AssistantError, match="mode must be one of"):
        assistant.search("q", 5, "semantic")
    with pytest.raises(AssistantError, match="k must be between 1 and 50"):
        assistant.search("q", 0)


def test_a_generator_refusal_becomes_a_structured_refusal():
    class Declines:
        name = "declines"

        def generate(self, question, top, idf):
            return Generated(refusal="UNSUPPORTED_ANSWER")

    a = Assistant(offline_settings(), store=MemoryStore(), generator=Declines())
    a.ingest_folder()
    res = a.ask("How often are high risk customers reviewed?")
    assert res["refused"] and res["refusal_reason"] == "UNSUPPORTED_ANSWER"
    assert res["refusal_detail"] == "the generator declined" and res["citations"] == []
