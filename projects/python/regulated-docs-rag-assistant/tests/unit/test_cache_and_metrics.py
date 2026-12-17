# Unit tests for the Redis answer and embedding cache, the fixed window rate limiter (Redis and
# in-process) with a fake Redis, and the Prometheus text rendering.
#
# Author: Animesh Kumar Dubey

import numpy as np

from regrag.cache import Cache, LocalRateLimiter
from regrag.metrics import Metrics


class FakeRedis:
    """The few commands the cache uses, in a dict."""

    def __init__(self, fail: bool = False) -> None:
        self.data: dict[str, object] = {}
        self.fail = fail

    def _check(self):
        if self.fail:
            raise ConnectionError("redis down")

    def get(self, key):
        self._check()
        v = self.data.get(key)
        return v.encode() if isinstance(v, str) else v

    def set(self, key, value, ex=None):
        self._check()
        self.data[key] = value

    def incr(self, key):
        self._check()
        self.data[key] = int(self.data.get(key, 0)) + 1
        return self.data[key]

    def expire(self, key, seconds):
        return True

    def ping(self):
        self._check()
        return True


def test_answer_cache_round_trip_and_key():
    c = Cache(FakeRedis(), prefix="t:")
    key = c.answer_key("How LONG?", "2026-01-01", "hybrid", "v1")
    assert key.startswith("t:ans:v1:") and key == c.answer_key(" how long? ", "2026-01-01", "hybrid", "v1")
    assert key != c.answer_key("how long?", "2026-01-01", "hybrid", "v2")
    assert c.get_answer(key) is None
    c.put_answer(key, {"a": 1})
    assert c.get_answer(key) == {"a": 1}
    assert c.stats["answer_hits"] == 1 and c.stats["answer_misses"] == 1


def test_embedding_cache():
    c = Cache(FakeRedis())
    v = np.arange(4, dtype=np.float32)
    assert c.get_embedding("e", "q", 4) is None
    c.put_embedding("e", "q", v)
    assert np.array_equal(c.get_embedding("e", "Q", 4), v)
    assert c.get_embedding("e", "q", 8) is None  # wrong size counts as a miss


def test_rate_limit_and_fail_open():
    c = Cache(FakeRedis())
    assert [c.allow("ip:1", 2, 60)[0] for _ in range(3)] == [True, True, False]
    assert c.stats["rate_limited"] == 1
    down = Cache(FakeRedis(fail=True))
    assert down.allow("ip:1", 1, 60) == (True, 1) and down.get_answer("k") is None
    assert down.stats["errors"] == 2 and not down.ping()
    local = LocalRateLimiter()
    assert [local.allow("x", 1, 60)[0] for _ in range(2)] == [True, False]
    assert local.allow("x", 0, 60) == (True, 0)


def test_metrics_render():
    m = Metrics()
    m.inc("regrag_ask_total", "Questions", outcome="answered")
    m.inc("regrag_ask_total", "Questions", outcome="answered")
    m.observe("regrag_ask_latency_ms", 3.0, "Latency", mode="hybrid")
    text = m.render()
    assert 'regrag_ask_total{outcome="answered"} 2' in text
    assert 'regrag_ask_latency_ms_bucket{mode="hybrid",le="5"} 1' in text
    assert 'regrag_ask_latency_ms_bucket{mode="hybrid",le="2"} 0' in text
    assert 'regrag_ask_latency_ms_count{mode="hybrid"} 1' in text
