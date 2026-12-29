# Tests for the memory and Redis caches, the fixed-window rate limiter and
# Prometheus metrics output.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from graphrag_kb.cache import MemoryCache, RateLimiter, RedisCache, answer_key
from graphrag_kb.metrics import Registry


class Clock:
    def __init__(self, t: float = 1000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def test_memory_cache_ttl_and_eviction():
    clock = Clock()
    cache = MemoryCache(max_items=2, clock=clock)
    cache.set("a", "1", 10)
    assert cache.get("a") == "1"
    clock.t += 11
    assert cache.get("a") is None
    cache.set("b", "2", 60)
    cache.set("c", "3", 60)
    cache.set("d", "4", 60)
    assert cache.get("b") is None and cache.get("d") == "4"


def test_answer_key_depends_on_revision_mode_and_normalised_question():
    key = answer_key("a-3", "standin", "auto", "Who  leads Payments?")
    assert key == answer_key("a-3", "standin", "auto", "who leads Payments?")
    assert key != answer_key("a-4", "standin", "auto", "Who leads Payments?")
    assert key != answer_key("b-3", "standin", "auto", "Who leads Payments?")
    assert key != answer_key("a-3", "a model", "auto", "Who leads Payments?")
    assert key != answer_key("a-3", "standin", "local", "Who leads Payments?")
    # the guard for multi-word names reads the capitals, so they are part of the question
    assert key != answer_key("a-3", "standin", "auto", "Who leads payments?")


def test_rate_limiter_fixed_window():
    clock = Clock(120.0)
    limiter = RateLimiter(MemoryCache(clock=lambda: clock.t), 2, clock=clock)
    assert limiter.check("key:a").allowed and limiter.check("key:a").allowed
    blocked = limiter.check("key:a")
    assert not blocked.allowed and blocked.remaining == 0 and 1 <= blocked.retry_after_s <= 61
    assert limiter.check("key:b").allowed  # per subject
    clock.t += 60
    assert limiter.check("key:a").allowed  # next window


def test_rate_limiter_disabled():
    assert RateLimiter(MemoryCache(), 0).check("x").allowed


def test_redis_cache_fails_open():
    class Broken:
        def register_script(self, _s):
            def run(**_kw):
                raise ConnectionError("down")

            return run

        def get(self, _k):
            raise ConnectionError("down")

        def set(self, *_a, **_kw):
            raise ConnectionError("down")

        def ping(self):
            raise ConnectionError("down")

    cache = RedisCache("redis://unused", client=Broken())
    assert cache.get("k") is None
    cache.set("k", "v", 10)
    assert cache.incr_window("k", 1000) == 0 and cache.ping() is False
    assert cache.errors == 3
    assert RateLimiter(cache, 1).check("s").allowed


def test_registry_renders_prometheus_text():
    reg = Registry()
    reg.counter("kg_queries_total", "Queries.")
    reg.histogram("kg_query_duration_seconds", "Latency.")
    reg.gauge("kg_graph_objects", "Objects.", lambda: {"entities": 3.0})
    reg.inc("kg_queries_total", labels={"mode": "local"})
    reg.inc("kg_queries_total", labels={"mode": "local"})
    reg.observe("kg_query_duration_seconds", 0.02, {"mode": "local"})
    text = reg.render()
    assert "# TYPE kg_queries_total counter" in text
    assert 'kg_queries_total{mode="local"} 2' in text
    assert 'kg_query_duration_seconds_bucket{mode="local",le="0.025"} 1' in text
    assert 'kg_query_duration_seconds_count{mode="local"} 1' in text
    assert "kg_graph_objects" in text
    assert reg.value("kg_queries_total", {"mode": "local"}) == 2


def test_redis_tls_options():
    from graphrag_kb.cache import redis_options

    plain = redis_options("redis://localhost:6379/10")
    assert "ssl_cert_reqs" not in plain and plain["decode_responses"] is True
    tls = redis_options("rediss://:key@cache.example.invalid:6380/3", ca_cert="-----BEGIN CERTIFICATE-----")
    assert tls["ssl_cert_reqs"] == "required" and tls["ssl_ca_data"].startswith("-----BEGIN")
    import redis

    client = redis.Redis.from_url("rediss://:key@cache.example.invalid:6380/3", **tls)
    kwargs = client.connection_pool.connection_kwargs
    assert client.connection_pool.connection_class.__name__ == "SSLConnection" and kwargs["db"] == 3
