# Author: Animesh Kumar Dubey

"""Redis (needs REDIS_URL, normally DB 10; every test uses its own key prefix and deletes its keys)."""

from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from graphrag_kb.api import create_app
from graphrag_kb.cache import RateLimiter, RedisCache
from graphrag_kb.config import parse_redis_url
from graphrag_kb.llm.base import LLMResponse, UsageMeter
from graphrag_kb.llm.factory import MeteredChatModel
from graphrag_kb.runtime import build_runtime
from graphrag_kb.store.memory import MemoryStore

from .conftest import REDIS_URL, corpus_docs, offline_settings, unique

pytestmark = pytest.mark.redis


@pytest.fixture
def prefix():
    if not REDIS_URL:
        pytest.skip("REDIS_URL is not set")
    value = unique("kgtest") + ":"
    yield value
    import redis

    client = redis.Redis.from_url(REDIS_URL)
    keys = list(client.scan_iter(f"{value}*"))
    if keys:
        client.delete(*keys)


def test_uses_the_configured_db(prefix):
    cache = RedisCache(REDIS_URL, prefix)
    cache.set("probe", "1", 5)
    db = parse_redis_url(REDIS_URL).db
    assert cache.client.connection_pool.connection_kwargs.get("db", 0) == db
    assert cache.get("probe") == "1" and cache.client.ttl(f"{prefix}probe") <= 5


def test_ttl_expiry(prefix):
    cache = RedisCache(REDIS_URL, prefix)
    cache.set("short", "v", 1)
    time.sleep(1.2)
    assert cache.get("short") is None


def test_rate_limit_is_shared_between_instances(prefix):
    a = RateLimiter(RedisCache(REDIS_URL, prefix), 3)
    b = RateLimiter(RedisCache(REDIS_URL, prefix), 3)
    decisions = [a.check("key:x").allowed, b.check("key:x").allowed, a.check("key:x").allowed, b.check("key:x").allowed]
    assert decisions == [True, True, True, False]
    keys = list(RedisCache(REDIS_URL, prefix).client.scan_iter(f"{prefix}rl:*"))
    assert keys and all("key:x" not in k for k in keys)  # the subject is hashed
    assert all(0 < RedisCache(REDIS_URL, prefix).client.pttl(k) <= 60_000 for k in keys)


def test_llm_cache_is_shared(prefix):
    calls = []

    class Inner:
        name = "fake-model"

        def complete(self, prompt, *, prompt_version, max_tokens=1024, json_mode=False):
            calls.append(prompt)
            return LLMResponse("reply", "fake-model", 7, 3)

    first = MeteredChatModel(Inner(), UsageMeter(), RedisCache(REDIS_URL, prefix))
    second_meter = UsageMeter()
    second = MeteredChatModel(Inner(), second_meter, RedisCache(REDIS_URL, prefix))
    first.complete("same prompt", prompt_version="extract_graph.v1")
    assert second.complete("same prompt", prompt_version="extract_graph.v1").cached
    second.complete("same prompt", prompt_version="extract_graph.v2")
    assert len(calls) == 2 and second_meter.cached_calls == 1
    key = first.cache_key("same prompt", "extract_graph.v1")
    assert key.startswith("llm:fake-model:extract_graph.v1:")


def test_answer_cache_hit_across_api_instances_and_revision_bump(prefix):
    def client(store):
        rt = build_runtime(offline_settings(api_keys=("k",)), store=store, cache=RedisCache(REDIS_URL, prefix))
        return TestClient(create_app(rt)), rt

    store = MemoryStore()
    one, rt = client(store)
    rt.indexer.index(corpus_docs())
    two, _ = client(store)
    question = {"question": "Who leads the Payments team?"}
    assert one.post("/query", json=question).headers["X-Cache"] == "miss"
    assert two.post("/query", json=question).headers["X-Cache"] == "hit"
    rt.indexer.rebuild_communities()  # a new revision invalidates cached answers
    assert two.post("/query", json=question).headers["X-Cache"] == "miss"


def test_delete_and_a_redis_that_is_away(prefix):
    cache = RedisCache(REDIS_URL, prefix)
    cache.set("bad-reply", "v", 60)
    cache.delete("bad-reply")
    assert cache.get("bad-reply") is None
    away = RedisCache("redis://localhost:1/0", prefix)
    away.set("k", "v", 60)
    away.delete("k")  # fails open, like every other call
    assert away.get("k") is None and not away.ping()
