# Tests for the memory and Redis caches, cache keys, the rate limiter and fail-
# open behaviour.
#
# Author: Animesh Kumar Dubey

from sqlagent.cache import MemoryCache, RateLimiter, RedisCache, ask_key, open_cache, result_key


class Clock:
    def __init__(self, t=0.0):
        self.t = t

    def __call__(self):
        return self.t


def test_memory_cache_ttl_and_eviction():
    clock = Clock()
    cache = MemoryCache(max_items=2, clock=clock)
    cache.set("a", "1", 10)
    clock.t = 5
    assert cache.get("a") == "1"
    clock.t = 11
    assert cache.get("a") is None
    for k in "xyz":
        cache.set(k, k, 100)
    assert cache.get("x") is None and cache.get("z") == "z"


def test_keys_depend_on_data_version_and_sql():
    assert result_key("v1", "SELECT 1") != result_key("v2", "SELECT 1")
    assert result_key("v1", "SELECT 1") == result_key("v1", "SELECT 1")
    assert ask_key("abc") == "ask:abc"


def test_rate_limiter_window():
    clock = Clock(1000.0)
    limiter = RateLimiter(MemoryCache(), 2, clock=clock)
    assert limiter.check("u").allowed and limiter.check("u").allowed
    blocked = limiter.check("u")
    assert not blocked.allowed and blocked.retry_after_s > 0 and blocked.remaining == 0
    assert limiter.check("other").allowed
    clock.t += 61
    assert limiter.check("u").allowed
    assert RateLimiter(MemoryCache(), 0).check("u").allowed


class BrokenRedis:
    def register_script(self, _):
        def run(**_):
            raise ConnectionError("down")

        return run

    def get(self, *_):
        raise ConnectionError("down")

    def set(self, *_, **__):
        raise ConnectionError("down")

    def ping(self):
        raise ConnectionError("down")


def test_redis_cache_fails_open():
    cache = RedisCache("redis://unused/14", client=BrokenRedis())
    assert cache.get("k") is None
    cache.set("k", "v", 10)
    assert cache.incr_window("k", 1000) == 0 and not cache.ping()
    assert cache.errors == 3
    assert RateLimiter(cache, 1).check("u").allowed


def test_open_cache_without_url_is_memory():
    assert open_cache(None).backend == "memory"
