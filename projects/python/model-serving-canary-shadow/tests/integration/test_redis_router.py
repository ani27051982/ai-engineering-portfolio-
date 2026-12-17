# Author: Animesh Kumar Dubey

"""RedisRouterStore against a real Redis: shared state, pub/sub invalidation, the lock."""

from __future__ import annotations

import time

import pytest
import redis

from app.router_store import ReleaseLockBusy, RedisRouterStore
from app.routing import Mode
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
