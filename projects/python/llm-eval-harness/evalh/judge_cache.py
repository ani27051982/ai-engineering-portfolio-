# Author: Animesh Kumar Dubey

"""Judge-result cache in Redis.

A judge verdict depends only on the judge (provider, model, prompt version, and the server when it is not
the provider's own), the rubric and reference,
the customer message and the agent's answer. CachedJudge hashes exactly those into the key

    <prefix>judge:v1:<sha256 of the canonical JSON of the six fields>

and stores the verdict as JSON with SET EX (default TTL 7 days). Re-running an unchanged case whose agent
gives the same answer reuses the verdict instead of paying for another judge call. Only successful verdicts
are cached; a judge_error is always retried on the next run. Invalidation is explicit three ways: a new
judge model or prompt changes the key, the TTL ages entries out, and `evalh judge-cache clear` deletes them.

If Redis is unreachable the judge is called directly and the verdict is marked cache 'unavailable';
after a failure the cache is skipped for 30 s, so an unreachable Redis costs one timeout, not one per
trial. The run never fails because of the cache.
"""

from __future__ import annotations

import hashlib
import json
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable
from typing import Any

from .judge import Judge, JudgeResult, check_verdict
from .suite import JudgeSpec

KEY_VERSION = "v1"


class _Skipped(Exception):
    """Redis failed recently; the cache is bypassed without trying it."""


class CachedJudge:
    def __init__(self, inner: Judge, client: Any, *, prefix: str = "evalh:",
                 ttl_s: int = 7 * 24 * 3600, log: Callable[[str], None] | None = None):
        self.inner, self.client, self.prefix, self.ttl_s = inner, client, prefix, ttl_s
        self.label = inner.label
        self.counts: Counter[str] = Counter()
        self._lock = threading.Lock()
        self._warned = False
        self._down_until = 0.0
        self.retry_after_s = 30.0
        self._log = log or (lambda line: print(line, file=sys.stderr, flush=True))

    @property
    def stats_key(self) -> str:
        return f"{self.prefix}judge:stats"

    def key(self, spec: JudgeSpec, user_message: str, answer: str) -> str:
        material = json.dumps({
            "judge": self.inner.label,
            "judge_version": getattr(self.inner, "cache_version", ""),
            "rubric": spec.rubric,
            "reference": spec.reference,
            "input": user_message,
            "output": answer,
        }, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        return f"{self.prefix}judge:{KEY_VERSION}:{hashlib.sha256(material.encode('utf-8')).hexdigest()}"

    def grade(self, spec: JudgeSpec, user_message: str, answer: str) -> JudgeResult:
        key = self.key(spec, user_message, answer)
        try:
            if time.monotonic() < self._down_until:
                raise _Skipped()
            raw = self.client.get(key)
        except Exception as exc:  # redis.ConnectionError, TimeoutError: grade without the cache
            self._unavailable(exc)
            result = self.inner.grade(spec, user_message, answer)
            result.cache = "unavailable"
            return result
        if raw is not None:
            try:
                data = json.loads(raw)
                score, reason = check_verdict(data)
                self._count("hit")
                return JudgeResult(score, reason, None, data.get("attempts", 1), cache="hit")
            except (ValueError, RecursionError):
                pass  # an entry we cannot read is treated as a miss and overwritten
        result = self.inner.grade(spec, user_message, answer)
        result.cache = "miss"
        self._count("miss")
        if result.score is not None:
            value = json.dumps({"score": result.score, "reason": result.reason, "attempts": result.attempts,
                                "judge": self.inner.label})
            try:
                self.client.set(key, value, ex=self.ttl_s)
            except Exception as exc:
                self._unavailable(exc)
        return result

    def _count(self, outcome: str) -> None:
        with self._lock:
            self.counts[outcome] += 1
        try:  # shared counters across workers, for `evalh judge-cache stats`
            self.client.hincrby(self.stats_key, {"hit": "hits", "miss": "misses"}[outcome], 1)
        except Exception:
            pass

    def _unavailable(self, exc: BaseException) -> None:
        with self._lock:
            self.counts["unavailable"] += 1
            if not isinstance(exc, _Skipped):
                self._down_until = time.monotonic() + self.retry_after_s
            warn = not self._warned
            self._warned = True
        if warn:
            self._log(f"warning: judge cache unavailable, grading without it: {type(exc).__name__}: {exc}")


def cache_stats(client: Any, prefix: str) -> dict[str, int]:
    keys = sum(1 for _ in client.scan_iter(match=f"{prefix}judge:{KEY_VERSION}:*", count=500))
    counters = {k.decode() if isinstance(k, bytes) else k: int(v)
                for k, v in client.hgetall(f"{prefix}judge:stats").items()}
    return {"entries": keys, "hits": counters.get("hits", 0), "misses": counters.get("misses", 0)}


def clear_cache(client: Any, prefix: str) -> int:
    """Delete every cached verdict and the counters under the prefix. Returns the number of keys deleted."""
    deleted = 0
    batch: list[Any] = []
    for key in client.scan_iter(match=f"{prefix}judge:*", count=500):
        batch.append(key)
        if len(batch) >= 500:
            deleted += client.unlink(*batch)
            batch = []
    if batch:
        deleted += client.unlink(*batch)
    return deleted
