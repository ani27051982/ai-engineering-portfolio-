# Integration tests against a real Redis 7: the answer and embedding cache with TTLs, the fixed
# window rate limit, and an assistant answering from the cache.
#
# Author: Animesh Kumar Dubey

import uuid

import numpy as np
import pytest

from regrag.assistant import Assistant
from regrag.cache import open_cache
from regrag.store import MemoryStore

from ..conftest import offline_settings

pytestmark = [pytest.mark.integration, pytest.mark.redis]


@pytest.fixture
def cache():
    import os

    prefix = f"regrag-it-{uuid.uuid4().hex[:8]}:"
    c = open_cache(offline_settings(redis_url=os.environ["REDIS_URL"], redis_prefix=prefix, cache_answer_ttl_s=30))
    yield c
    for key in c.client.scan_iter(f"{prefix}*"):
        c.client.delete(key)


def test_answer_and_embedding_cache(cache):
    assert cache.ping()
    key = cache.answer_key("How long?", "2026-12-01", "hybrid", "v1")
    cache.put_answer(key, {"answer": "six years"})
    assert cache.get_answer(key) == {"answer": "six years"}
    assert 0 < cache.client.ttl(key) <= 30
    v = np.linspace(0, 1, 384, dtype=np.float32)
    cache.put_embedding("hashing-stand-in-384", "q", v)
    assert np.array_equal(cache.get_embedding("hashing-stand-in-384", "Q", 384), v)


def test_rate_limit_window(cache):
    results = [cache.allow("ip:test", 3, 60) for _ in range(4)]
    assert [ok for ok, _ in results] == [True, True, True, False]
    assert [rem for _, rem in results[:3]] == [2, 1, 0]


def test_assistant_answers_from_redis(cache):
    a = Assistant(offline_settings(), store=MemoryStore(), cache=cache)
    a.ingest_folder()
    q = "How often are critical vendors reviewed?"
    first, second = a.ask(q), a.ask(q)
    assert (first["cache"], second["cache"]) == ("miss", "hit")
    assert first["answer"] == second["answer"] and first["citations"] == second["citations"]
    assert a.health()["cache"]["answer_hits"] == 1
