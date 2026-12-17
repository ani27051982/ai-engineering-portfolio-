# Author: Animesh Kumar Dubey

"""Integration tests against a real Redis. Skipped unless REDIS_URL is set.

    REDIS_URL=redis://localhost:6379/4 python -m pytest -m redis

Every key lives under a prefix of its own (evalh-it-<random>:) and is deleted afterwards; the database
index is never flushed.
"""

import json
import time

import pytest

from evalh.cli import main
from evalh.judge import JudgeResult, StandInJudge
from evalh.judge_cache import CachedJudge, cache_stats, clear_cache
from evalh.redis_support import RedisSettings, make_client
from evalh.run_lock import RunLock, RunLockHeld, lock_key
from evalh.suite import JudgeSpec
from tests.conftest import REDIS_URL, SUITE_PATH

pytestmark = [
    pytest.mark.redis,
    pytest.mark.skipif(not REDIS_URL, reason="needs Redis: set REDIS_URL"),
]

SPEC = JudgeSpec(rubric="Says it is `eligible`.", reference="It is eligible for a refund.")


class CountingJudge(StandInJudge):
    def __init__(self):
        self.calls = 0

    def grade(self, spec, user_message, answer):
        self.calls += 1
        return super().grade(spec, user_message, answer)


def test_judge_cache_round_trip_with_ttl(redis_env):
    env, client, prefix = redis_env
    inner = CountingJudge()
    judge = CachedJudge(inner, make_client(RedisSettings.from_env(env)), prefix=prefix, ttl_s=300)
    a = judge.grade(SPEC, "refund QM-1002", "It is eligible for a refund.")
    b = judge.grade(SPEC, "refund QM-1002", "It is eligible for a refund.")
    c = judge.grade(SPEC, "refund QM-1002", "It is not eligible.")
    assert (a.cache, b.cache, c.cache, inner.calls) == ("miss", "hit", "miss", 2)
    key = judge.key(SPEC, "refund QM-1002", "It is eligible for a refund.")
    assert 0 < client.ttl(key) <= 300
    stored = json.loads(client.get(key))
    assert stored["score"] == a.score and stored["judge"] == inner.label
    assert cache_stats(client, prefix) == {"entries": 2, "hits": 1, "misses": 2}


def test_judge_errors_are_not_cached_and_clear_deletes_entries(redis_env):
    env, client, prefix = redis_env

    class Failing(StandInJudge):
        def grade(self, spec, user_message, answer):
            return JudgeResult(None, "", "judge_error: malformed verdict twice (x)", 2)

    judge = CachedJudge(Failing(), make_client(RedisSettings.from_env(env)), prefix=prefix)
    judge.grade(SPEC, "m", "error case")
    assert client.get(judge.key(SPEC, "m", "error case")) is None
    assert clear_cache(client, prefix) >= 3  # two verdicts from the previous test plus the counters
    assert cache_stats(client, prefix) == {"entries": 0, "hits": 0, "misses": 0}


def test_run_lock_is_exclusive_and_only_the_owner_releases(redis_env):
    _, client, prefix = redis_env
    key = lock_key(prefix, "support-agent", "abc1234")
    first, second = RunLock(client, key, ttl_s=30, owner="coord-a"), RunLock(client, key, ttl_s=30, owner="coord-b")
    assert first.acquire() and not second.acquire()
    assert first.holder()[0] == "coord-a" and 0 < first.holder()[1] <= 30
    assert second.release() is False and client.get(key) == b"coord-a"   # not the owner: nothing deleted
    assert second.extend() is False
    client.expire(key, 5)
    assert first.extend() and client.ttl(key) > 5
    assert first.release() and client.get(key) is None
    assert second.acquire() and second.release()


def test_run_lock_renews_while_held_and_expires_after_a_crash(redis_env):
    _, client, prefix = redis_env
    key = lock_key(prefix, "support-agent", "renew01")
    with RunLock(client, key, ttl_s=3, owner="coord-a"):
        time.sleep(4.2)  # longer than the TTL: the renewal thread kept it
        assert client.get(key) == b"coord-a"
        with pytest.raises(RunLockHeld, match="held by coord-a"):
            RunLock(client, key, ttl_s=3, owner="coord-b").__enter__()
    assert client.get(key) is None
    crashed = RunLock(client, key, ttl_s=3, owner="coord-crashed")
    assert crashed.acquire()  # no release, no renewal: like a coordinator killed mid-run
    time.sleep(3.3)
    assert RunLock(client, key, ttl_s=3, owner="coord-c").acquire()
    client.delete(key)


def test_cli_second_run_hits_the_judge_cache_and_lock_blocks_a_concurrent_run(redis_env, tmp_path, capsys):
    env, client, prefix = redis_env
    env = {**env, "GIT_SHA": "cli-lock-1"}
    assert main(["run", str(SUITE_PATH), "--target", "demo", "--out", str(tmp_path / "a")], env) == 0
    first = json.loads((tmp_path / "a" / "results.json").read_text())["summary"]["judge_cache"]
    assert first["hits"] + first["misses"] == 18 and first["misses"] >= 6
    assert main(["run", str(SUITE_PATH), "--target", "demo", "--out", str(tmp_path / "b")], env) == 0
    out = capsys.readouterr()
    assert "Judge cache (Redis): 18 hit(s), 0 miss(es)" in out.out
    assert f"Run lock {prefix}lock:run:support-agent:cli-lock-1 taken" in out.err
    assert client.get(f"{prefix}lock:run:support-agent:cli-lock-1") is None  # released after the run
    client.set(f"{prefix}lock:run:support-agent:cli-lock-1", "someone-else", ex=30)
    assert main(["run", str(SUITE_PATH), "--target", "demo", "--out", str(tmp_path / "c")], env) == 4
    assert "is held by someone-else" in capsys.readouterr().err
    assert main(["judge-cache", "stats"], env) == 0
    assert "hit(s)" in capsys.readouterr().out
