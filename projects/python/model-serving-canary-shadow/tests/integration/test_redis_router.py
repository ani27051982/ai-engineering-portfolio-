# Author: Animesh Kumar Dubey

"""RedisRouterStore against a real Redis: shared state, pub/sub invalidation, the lock."""

from __future__ import annotations

import threading
import time

import pytest
import redis

from app.router_store import ReleaseLockBusy, RedisRouterStore
from app.routing import Mode, RouterState
from tests.conftest import INTEGRATION_ENV, MODEL_NAME

pytestmark = pytest.mark.redis


def _store(registry, prefix, **kwargs) -> RedisRouterStore:
    return RedisRouterStore.from_url(INTEGRATION_ENV["REDIS_URL"], registry, MODEL_NAME,
                                     prefix=prefix, **kwargs)


def _wait(predicate, timeout_s: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


def test_first_replica_seeds_state_from_the_registry(registry, redis_prefix):
    store = _store(registry, redis_prefix, listen=False)
    state = store.get()
    assert (state.production_version, state.candidate_version, state.mode) == ("v1", None, Mode.OFF)
    raw = redis.Redis.from_url(INTEGRATION_ENV["REDIS_URL"]).get(f"{redis_prefix}router:{MODEL_NAME}")
    assert b'"production_version": "v1"' in raw


def test_a_change_reaches_the_other_replica_through_pubsub(registry, redis_prefix):
    changes = []
    # A 60 s cache TTL: only the pub/sub message can make B see the change quickly.
    a = _store(registry, redis_prefix, cache_ttl_s=60, replica_id="a")
    b = _store(registry, redis_prefix, cache_ttl_s=60, replica_id="b", on_change=changes.append)
    try:
        assert a.wait_subscribed() and b.wait_subscribed()
        assert b.get().candidate_version is None  # cached for 60 s from here
        new = a.get()
        new.candidate_version, new.mode, new.canary_percent = "v2", Mode.CANARY, 25.0
        with a.release_lock():
            a.put(new)
        assert _wait(lambda: b.get().candidate_version == "v2")
        state = b.get()
        assert (state.mode, state.canary_percent, state.window_id) == (Mode.CANARY, 25.0,
                                                                         new.window_id)
        assert _wait(lambda: changes and changes[-1].candidate_version == "v2")
        assert b.stats()["invalidations"] >= 1
    finally:
        a.close()
        b.close()


def test_release_lock_admits_one_holder(registry, redis_prefix):
    a = _store(registry, redis_prefix, listen=False, lock_ttl_s=5)
    b = _store(registry, redis_prefix, listen=False, lock_ttl_s=5)
    with a.release_lock():
        with pytest.raises(ReleaseLockBusy):
            with b.release_lock():
                pass
    with b.release_lock():  # released by A's compare-and-delete
        pass


def test_lock_is_only_released_by_its_holder(registry, redis_prefix):
    client = redis.Redis.from_url(INTEGRATION_ENV["REDIS_URL"])
    a = _store(registry, redis_prefix, listen=False, lock_ttl_s=0.2)
    with a.release_lock():
        time.sleep(0.3)  # A's lock expired...
        assert client.set(f"{redis_prefix}lock:release:{MODEL_NAME}", "other", nx=True, px=5000)
    # ...and A's release did not delete the lock that someone else now holds
    assert client.get(f"{redis_prefix}lock:release:{MODEL_NAME}") == b"other"


def test_an_admin_read_never_comes_from_the_cache(registry, redis_prefix):
    a = _store(registry, redis_prefix, listen=False, cache_ttl_s=60)
    b = _store(registry, redis_prefix, listen=False, cache_ttl_s=60)
    with b.release_lock():
        b.put(RouterState("v1", "v2", Mode.SHADOW, window_id="w2"))
    b._retry_at = time.monotonic() + 60  # b had a read error: requests stay on the cache
    with a.release_lock():
        a.put(RouterState("v1", "v3", Mode.SHADOW, window_id="w3"))
    assert b.get().candidate_version == "v2"
    with b.release_lock():
        assert b.read_locked().candidate_version == "v3"


def test_a_read_that_began_before_a_change_does_not_undo_it(registry, redis_prefix):
    store = _store(registry, redis_prefix, listen=False, cache_ttl_s=60)
    store.get()
    read, reading, go_on = store._read, threading.Event(), threading.Event()

    def slow_read():
        old = read()
        if not reading.is_set():
            reading.set()
            go_on.wait(10)
        return old

    store._read = slow_read
    store._dirty = True
    late = threading.Thread(target=store.get)
    late.start()
    assert reading.wait(10)
    with store.release_lock():
        store.put(RouterState("v1", "v2", Mode.SHADOW, window_id="w"))
    go_on.set()
    late.join(10)
    assert _wait(lambda: store._reading is None, 10)
    assert store.get().candidate_version == "v2"


class SlowRegistry:
    """A registry whose database went away: each question takes 2 s and fails."""

    def __init__(self) -> None:
        self.down = False
        self.asked = 0

    def get_production(self):
        self.asked += 1
        if self.down:
            time.sleep(2)
            raise ConnectionError("no free connection")
        return "v1"


def test_a_registry_outage_does_not_hold_up_requests(redis_prefix):
    slow = SlowRegistry()
    store = _store(slow, redis_prefix, listen=False, cache_ttl_s=0.1)
    assert store.get().production_version == "v1"
    slow.down = True
    time.sleep(0.15)
    first = threading.Thread(target=store.get)  # starts the read and meets the outage
    asked, took = slow.asked, []
    first.start()
    assert _wait(lambda: slow.asked == asked + 1)
    for _ in range(30):  # 1.5 s, much longer than the cache lives
        start = time.monotonic()
        assert store.get().production_version == "v1"
        took.append(time.monotonic() - start)
        time.sleep(0.05)
    first.join()
    assert sorted(took)[15] < 0.05 and max(took) < 1.0
    assert slow.asked == asked + 1  # not again before retry_after_s


def test_an_outage_keeps_the_production_version_of_the_registry(redis_prefix):
    """The router state still says v1 (the write after a promotion failed), the registry v2."""
    slow = SlowRegistry()
    store = _store(slow, redis_prefix, listen=False, cache_ttl_s=0)
    assert store.get().production_version == "v1"
    slow.get_production = lambda: "v2"
    assert store.get().production_version == "v2"
    del slow.get_production
    slow.down = True
    store.get()
    assert _wait(lambda: store._reading is None, 10)
    assert store.get().production_version == "v2"
    # but a later release by another replica counts
    other = _store(SlowRegistry(), redis_prefix, listen=False)
    with other.release_lock():
        other.read_locked()
        other.put(RouterState("v3", window_id="w3"))
    assert _wait(lambda: store.get().production_version == "v3", 10)


def test_own_changes_are_not_counted_as_changes_of_another_replica(registry, redis_prefix):
    a = _store(registry, redis_prefix, replica_id="gw")
    b = _store(registry, redis_prefix, replica_id="gw")  # the same id twice does no harm
    try:
        assert a.wait_subscribed() and b.wait_subscribed()
        with a.release_lock():
            a.put(RouterState("v1", "v2", Mode.SHADOW, window_id="w"))
        assert _wait(lambda: b.stats()["invalidations"] == 1)
        time.sleep(0.2)
        assert a.stats()["invalidations"] == 0
    finally:
        a.close()
        b.close()


def test_an_expired_lock_is_not_renewed(registry, redis_prefix):
    client = redis.Redis.from_url(INTEGRATION_ENV["REDIS_URL"])
    key = f"{redis_prefix}lock:release:{MODEL_NAME}"
    a = _store(registry, redis_prefix, listen=False, lock_ttl_s=5)
    with a.release_lock():
        client.pexpire(key, 1000)
        a.renew_lock()
        assert client.pttl(key) > 1000
        client.set(key, "other", px=5000)  # it expired and somebody else has it
        with pytest.raises(ReleaseLockBusy, match="expired"):
            a.renew_lock()
    assert client.get(key) == b"other"
