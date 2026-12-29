# Author: Animesh Kumar Dubey

"""Integration tests against Redis (REDIS_URL, DB 11). Each test uses its own key prefix."""

from __future__ import annotations

import time
import uuid
from dataclasses import replace

import pytest

from incident_agents.coord.coordination import IncidentLock, LockBusy, RedisCoordinator
from incident_agents.llm.base import ModelReply, Usage
from incident_agents.llm.factory import RateLimitedModel
from incident_agents.service import IncidentService

from .conftest import REDIS_URL

pytestmark = pytest.mark.redis


def test_lock_is_exclusive_and_fencing_tokens_increase(redis_coord):
    first = redis_coord.acquire("inc-1", "worker-a", 5000)
    assert first is not None
    assert redis_coord.acquire("inc-1", "worker-b", 5000) is None
    again = redis_coord.acquire("inc-1", "worker-a", 5000)  # re-entrant for the same owner
    assert again > first
    assert redis_coord.release("inc-1", "worker-b") is False  # only the owner can release
    assert redis_coord.release("inc-1", "worker-a") is True
    taken = redis_coord.acquire("inc-1", "worker-b", 5000)
    assert taken > again
    assert redis_coord.r.pttl(redis_coord.k("lock", "incident", "inc-1")) > 4000


def test_expired_lock_goes_to_the_next_worker_with_a_higher_fence(redis_coord):
    fence_a = redis_coord.acquire("inc-2", "worker-a", 150)
    time.sleep(0.25)
    fence_b = redis_coord.acquire("inc-2", "worker-b", 5000)
    assert fence_b is not None and fence_b > fence_a
    assert redis_coord.extend("inc-2", "worker-a", 5000) is False  # A learns it lost the lock
    assert redis_coord.extend("inc-2", "worker-b", 5000) is True


def test_incident_lock_renews_in_the_background_and_reports_loss(redis_coord):
    with IncidentLock(redis_coord, "inc-3", "worker-a", 300) as lock:
        time.sleep(0.8)  # well past the TTL; the renewer keeps it alive
        assert not lock.lost.is_set()
        with pytest.raises(LockBusy):
            IncidentLock(redis_coord, "inc-3", "worker-b", 300).__enter__()
        redis_coord.r.delete(redis_coord.k("lock", "incident", "inc-3"))  # e.g. failover
        assert lock.lost.wait(1.0)
    assert redis_coord.acquire("inc-3", "worker-b", 1000) is not None


def test_dedup_window_is_shared_between_instances(redis_coord):
    other = RedisCoordinator.from_url(REDIS_URL, redis_coord.prefix)
    assert redis_coord.claim_dedup("fp-1", "inc-a", 1) is None
    assert other.claim_dedup("fp-1", "inc-b", 1) == "inc-a"
    time.sleep(1.1)
    assert other.claim_dedup("fp-1", "inc-b", 1) is None


def test_scratchpad_round_trips_and_expires(redis_coord):
    redis_coord.scratch_write("run-1", "notes", {"seen": ["checkout"], "n": 2}, 60)
    redis_coord.scratch_write("run-1", "step", 3, 60)
    assert redis_coord.scratch_read("run-1") == {"notes": {"seen": ["checkout"], "n": 2}, "step": 3}
    ttl = redis_coord.r.ttl(redis_coord.k("scratch", "run-1"))
    assert 0 < ttl <= 60
    assert redis_coord.scratch_read("run-unknown") == {}


def test_fixed_window_rate_limit_is_shared(redis_coord):
    other = RedisCoordinator.from_url(REDIS_URL, redis_coord.prefix)
    results = [redis_coord.hit("actions:global", 3, 60) for _ in range(2)]
    results += [other.hit("actions:global", 3, 60) for _ in range(2)]
    assert results == [True, True, True, False]
    assert redis_coord.peek("actions:global", 3, 60) is False


def test_llm_rate_limiter_waits_on_the_shared_counter(redis_coord):
    class Echo:
        name = "echo"

        def complete(self, messages, tools=None):
            return ModelReply("ok", [], Usage(), "echo")

    waits: list[float] = []
    model = RateLimitedModel(
        Echo(), redis_coord, limit_per_min=2, max_wait_s=0.0, sleep=waits.append
    )
    model.complete([])
    model.complete([])
    with pytest.raises(Exception, match=r"(?i)rate"):
        model.complete([])


def test_delete_prefix_only_touches_its_own_keys(redis_coord):
    outsider = f"agent:other:{uuid.uuid4().hex[:6]}:keep"
    redis_coord.r.set(outsider, "1", ex=30)
    try:
        redis_coord.claim_dedup("fp", "inc", 30)
        redis_coord.scratch_write("r", "k", 1, 30)
        assert redis_coord.delete_prefix() == 2
        assert redis_coord.r.get(outsider) == "1"
        assert redis_coord.r.connection_pool.connection_kwargs.get("db") == 11
    finally:
        redis_coord.r.delete(outsider)


def test_duplicate_alerts_across_two_services_open_one_incident(make_platform, redis_coord):
    platform = make_platform()
    a = IncidentService(replace(platform, coord=redis_coord), owner="worker-a")
    b = IncidentService(
        replace(platform, coord=RedisCoordinator.from_url(REDIS_URL, redis_coord.prefix)),
        owner="worker-b",
    )
    scenario = platform.scenarios["s01-bad-deploy-checkout"]
    first = a.handle_alert(a.alert_for(scenario), run=False)
    second = b.handle_alert(b.alert_for(scenario))
    assert first["outcome"] == "opened"
    assert second == {"incident_id": first["incident_id"], "outcome": "deduplicated"}
    final = b.run_state(first["state"])
    assert final.status in {"mitigated", "awaiting_approval"}


def test_policy_rate_limit_through_redis(make_platform, redis_coord):
    from incident_agents.policy.engine import PolicyEngine

    platform = make_platform(action_rate_limit=1)
    policy = PolicyEngine(platform.settings, redis_coord)
    other = PolicyEngine(
        platform.settings, RedisCoordinator.from_url(REDIS_URL, redis_coord.prefix)
    )
    assert policy.consume() is True
    assert other.consume() is False


def test_the_fence_starts_above_what_the_run_has_seen(redis_coord):
    """Redis lost its memory (restart without persistence): the counter is gone, the run is not."""
    assert redis_coord.acquire("inc-9", "a", 5000, floor=41) == 42
    assert redis_coord.release("inc-9", "a")
    assert redis_coord.acquire("inc-9", "b", 5000) == 43


def test_a_closed_holder_is_replaced_in_the_dedup_window_by_one_worker(redis_coord):
    assert redis_coord.claim_dedup("fp", "inc-closed", 60) is None
    assert redis_coord.replace_dedup("fp", "inc-closed", "inc-new", 60) is None
    assert redis_coord.replace_dedup("fp", "inc-closed", "inc-late", 60) == "inc-new"
    assert redis_coord.claim_dedup("fp", "inc-x", 60) == "inc-new"
    assert 0 < redis_coord.r.ttl(redis_coord.k("dedup", "fp")) <= 60
    assert redis_coord.replace_dedup("fp-2", "inc-gone", "inc-new", 60) is None  # it expired


def test_a_refiring_alert_joins_its_new_incident(make_platform, redis_coord):
    service = IncidentService(replace(make_platform(), coord=redis_coord))
    scenario = service.p.scenarios["s05-memory-leak-recommendations"]
    outcomes = [service.handle_alert(service.alert_for(scenario))["outcome"]]
    outcomes += [
        service.handle_alert(service.alert_for(scenario), run=False)["outcome"] for _ in range(3)
    ]
    assert outcomes == ["opened", "opened", "deduplicated", "deduplicated"]
