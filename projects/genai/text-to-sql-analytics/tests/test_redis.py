# Author: Animesh Kumar Dubey

"""Redis (needs REDIS_URL, DB 14 locally): prefixed keys with TTLs, the rate-limit window
script and the API's cached ask records. Keys use a per-run prefix and are deleted."""

import pytest
import redis

from sqlagent.cache import RateLimiter, RedisCache, open_cache

from .conftest import REDIS_URL, unique

pytestmark = pytest.mark.redis


@pytest.fixture
def cache():
    if not REDIS_URL:
        pytest.skip("REDIS_URL is not set")
    prefix = unique("sqltest") + ":"
    c = open_cache(REDIS_URL, prefix)
    yield c
    client = redis.Redis.from_url(REDIS_URL)
    for key in client.scan_iter(f"{prefix}*"):
        client.delete(key)


def test_set_get_and_ttl(cache):
    assert isinstance(cache, RedisCache) and cache.ping()
    cache.set("k", "v", 30)
    assert cache.get("k") == "v"
    ttl = cache.client.ttl(cache.prefix + "k")
    assert 0 < ttl <= 30


def test_rate_limit_window_is_atomic(cache):
    limiter = RateLimiter(cache, 3)
    decisions = [limiter.check("user:it") for _ in range(4)]
    assert [d.allowed for d in decisions] == [True, True, True, False]
    assert decisions[-1].retry_after_s > 0
    keys = list(cache.client.scan_iter(f"{cache.prefix}rl:*"))
    assert keys and cache.client.pttl(keys[0]) > 0


def test_agent_uses_redis_for_results_and_asks(make_runtime, cache):
    rt = make_runtime()
    rt.agent.cache = cache
    first = rt.agent.ask("Number of orders by channel")
    second = rt.agent.ask("Number of orders by channel")
    assert second.cache_hit and not first.cache_hit
    assert cache.get(f"ask:{first.query_id}") is not None
    assert list(cache.client.scan_iter(f"{cache.prefix}result:*"))


def test_unreachable_redis_fails_open():
    c = RedisCache("redis://127.0.0.1:1/14", "sqltest:", timeout_s=0.2)
    assert c.get("x") is None and not c.ping()
    assert RateLimiter(c, 1).check("u").allowed
