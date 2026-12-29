# Author: Animesh Kumar Dubey

"""Shared coordination state: incident locks with fencing tokens, the alert dedup window, a short
term scratchpad per run and fixed window rate limits. In Redis when ``REDIS_URL`` is set (database
index and key prefix of this project only), in process otherwise.

Locking: ``SET lock NX PX ttl`` and ``INCR fence`` run in one Lua script, so whoever takes the lock
gets a token larger than every earlier holder's. The token travels with every checkpoint write and
the store refuses a token older than the last one that wrote to the run. A worker that paused past
its TTL (GC, network) therefore cannot overwrite the run of the worker that took over, even though
it still believes it holds the lock. The counter starts above the token stored with the run
(``floor``), so losing Redis's memory cannot hand out a token the store already refuses. A
background thread renews the lock while a run is executing: a failed renewal is tried again until
the TTL is really over, and it stops when the run shows no progress for ``max_idle_s``.
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Protocol

from ..config import Settings, redis_uses_tls


class LockBusy(RuntimeError):
    """Another worker holds the incident lock."""


class Coordinator(Protocol):
    backend: str

    def acquire(self, incident_id: str, owner: str, ttl_ms: int, floor: int = 0) -> int | None: ...
    def extend(self, incident_id: str, owner: str, ttl_ms: int) -> bool: ...
    def release(self, incident_id: str, owner: str) -> bool: ...
    def claim_dedup(self, fingerprint: str, incident_id: str, ttl_s: int) -> str | None: ...
    def replace_dedup(self, fingerprint: str, old: str, new: str, ttl_s: int) -> str | None: ...
    def scratch_write(self, run_id: str, key: str, value: Any, ttl_s: int) -> None: ...
    def scratch_read(self, run_id: str) -> dict[str, Any]: ...
    def hit(self, key: str, limit: int, window_s: int) -> bool: ...
    def peek(self, key: str, limit: int, window_s: int) -> bool: ...
    def ping(self) -> bool: ...


class MemoryCoordinator:
    backend = "memory"

    def __init__(self, clock: Any = time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._locks: dict[str, tuple[str, float]] = {}
        self._fences: dict[str, int] = {}
        self._dedup: dict[str, tuple[str, float]] = {}
        self._scratch: dict[str, dict[str, Any]] = {}
        self._counters: dict[str, tuple[int, int]] = {}

    def acquire(self, incident_id: str, owner: str, ttl_ms: int, floor: int = 0) -> int | None:
        now = self._clock()
        with self._lock:
            holder = self._locks.get(incident_id)
            if holder and holder[1] > now and holder[0] != owner:
                return None
            self._locks[incident_id] = (owner, now + ttl_ms / 1000)
            self._fences[incident_id] = max(self._fences.get(incident_id, 0), floor) + 1
            return self._fences[incident_id]

    def extend(self, incident_id: str, owner: str, ttl_ms: int) -> bool:
        now = self._clock()
        with self._lock:
            holder = self._locks.get(incident_id)
            if not holder or holder[0] != owner or holder[1] <= now:
                return False
            self._locks[incident_id] = (owner, now + ttl_ms / 1000)
            return True

    def release(self, incident_id: str, owner: str) -> bool:
        with self._lock:
            holder = self._locks.get(incident_id)
            if holder and holder[0] == owner:
                del self._locks[incident_id]
                return True
            return False

    def claim_dedup(self, fingerprint: str, incident_id: str, ttl_s: int) -> str | None:
        now = self._clock()
        with self._lock:
            existing = self._dedup.get(fingerprint)
            if existing and existing[1] > now:
                return existing[0]
            self._dedup[fingerprint] = (incident_id, now + ttl_s)
            return None

    def replace_dedup(self, fingerprint: str, old: str, new: str, ttl_s: int) -> str | None:
        """Point the fingerprint at ``new`` if it still names ``old``; else its present holder."""
        now = self._clock()
        with self._lock:
            existing = self._dedup.get(fingerprint)
            if existing and existing[1] > now and existing[0] != old:
                return existing[0]
            self._dedup[fingerprint] = (new, now + ttl_s)
            return None

    def scratch_write(self, run_id: str, key: str, value: Any, ttl_s: int) -> None:
        with self._lock:
            self._scratch.setdefault(run_id, {})[key] = json.loads(json.dumps(value, default=str))

    def scratch_read(self, run_id: str) -> dict[str, Any]:
        with self._lock:
            return dict(self._scratch.get(run_id, {}))

    def _window(self, window_s: int) -> int:
        return int(time.time() // window_s)

    def hit(self, key: str, limit: int, window_s: int) -> bool:
        with self._lock:
            w = self._window(window_s)
            cw, count = self._counters.get(key, (w, 0))
            count = count if cw == w else 0
            if count >= limit:
                return False
            self._counters[key] = (w, count + 1)
            return True

    def peek(self, key: str, limit: int, window_s: int) -> bool:
        with self._lock:
            w = self._window(window_s)
            cw, count = self._counters.get(key, (w, 0))
            return (count if cw == w else 0) < limit

    def ping(self) -> bool:
        return True


_ACQUIRE = """
if not redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then
  if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
local fence = redis.call('INCR', KEYS[2])
if fence <= tonumber(ARGV[3]) then
  fence = tonumber(ARGV[3]) + 1
  redis.call('SET', KEYS[2], ARGV[4])
end
return fence
"""
_REPLACE_DEDUP = """
local holder = redis.call('GET', KEYS[1])
if holder and holder ~= ARGV[1] then return holder end
redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
return false
"""
_EXTEND = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""
_RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""
_HIT = """
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
if n > tonumber(ARGV[1]) then return 0 end
return 1
"""


class RedisCoordinator:
    backend = "redis"

    def __init__(self, client: Any, prefix: str = "agent:") -> None:
        self.r = client
        self.prefix = prefix
        self._acquire = client.register_script(_ACQUIRE)
        self._extend = client.register_script(_EXTEND)
        self._release = client.register_script(_RELEASE)
        self._hit = client.register_script(_HIT)
        self._replace_dedup = client.register_script(_REPLACE_DEDUP)

    @classmethod
    def from_url(
        cls, url: str, prefix: str = "agent:", ca_cert: str | None = None
    ) -> RedisCoordinator:
        import redis

        # rediss:// turns TLS on (ElastiCache in-transit encryption, Azure Cache 6380, Memorystore)
        extra: dict[str, Any] = {}
        if ca_cert and redis_uses_tls(url):
            extra["ssl_ca_data"] = ca_cert  # Memorystore signs with its own server CA
        client = redis.Redis.from_url(
            url,
            socket_timeout=2.0,
            socket_connect_timeout=2.0,
            health_check_interval=30,
            decode_responses=True,
            **extra,
        )
        coordinator = cls(client, prefix)
        coordinator.tls = redis_uses_tls(url)
        return coordinator

    tls = False

    def k(self, *parts: str) -> str:
        return self.prefix + ":".join(parts)

    def acquire(self, incident_id: str, owner: str, ttl_ms: int, floor: int = 0) -> int | None:
        token = int(
            self._acquire(
                keys=[
                    self.k("lock", "incident", incident_id),
                    self.k("fence", "incident", incident_id),
                ],
                args=[owner, ttl_ms, floor, floor + 1],
            )
        )
        return token or None

    def extend(self, incident_id: str, owner: str, ttl_ms: int) -> bool:
        return bool(
            self._extend(keys=[self.k("lock", "incident", incident_id)], args=[owner, ttl_ms])
        )

    def release(self, incident_id: str, owner: str) -> bool:
        return bool(self._release(keys=[self.k("lock", "incident", incident_id)], args=[owner]))

    def claim_dedup(self, fingerprint: str, incident_id: str, ttl_s: int) -> str | None:
        key = self.k("dedup", fingerprint)
        if self.r.set(key, incident_id, nx=True, ex=ttl_s):
            return None
        return self.r.get(key)

    def replace_dedup(self, fingerprint: str, old: str, new: str, ttl_s: int) -> str | None:
        """Point the fingerprint at ``new`` if it still names ``old``; else its present holder."""
        return self._replace_dedup(keys=[self.k("dedup", fingerprint)], args=[old, new, ttl_s])

    def scratch_write(self, run_id: str, key: str, value: Any, ttl_s: int) -> None:
        name = self.k("scratch", run_id)
        pipe = self.r.pipeline()
        pipe.hset(name, key, json.dumps(value, default=str))
        pipe.expire(name, ttl_s)
        pipe.execute()

    def scratch_read(self, run_id: str) -> dict[str, Any]:
        return {k: json.loads(v) for k, v in self.r.hgetall(self.k("scratch", run_id)).items()}

    def hit(self, key: str, limit: int, window_s: int) -> bool:
        window = int(time.time() // window_s)
        return bool(self._hit(keys=[self.k("rl", key, str(window))], args=[limit, window_s * 1000]))

    def peek(self, key: str, limit: int, window_s: int) -> bool:
        window = int(time.time() // window_s)
        value = self.r.get(self.k("rl", key, str(window)))
        return int(value or 0) < limit

    def ping(self) -> bool:
        try:
            return bool(self.r.ping())
        except Exception:  # noqa: BLE001
            return False

    def delete_prefix(self) -> int:
        """Remove every key under this prefix (tests only; never FLUSHDB)."""
        keys = list(self.r.scan_iter(match=self.prefix + "*", count=500))
        return self.r.delete(*keys) if keys else 0


def make_coordinator(settings: Settings) -> Coordinator:
    if settings.redis_url:
        return RedisCoordinator.from_url(
            settings.redis_url, settings.redis_key_prefix, settings.redis_ca_cert
        )
    return MemoryCoordinator()


class _Lost(threading.Event):
    """Set when a renewal was refused, and also once the TTL has run out without a renewal."""

    def __init__(self, lock: IncidentLock) -> None:
        super().__init__()
        self._incident_lock = lock

    def is_set(self) -> bool:
        return super().is_set() or self._incident_lock.expired()


class IncidentLock:
    """Holds an incident lock for the duration of a run and renews it in the background.

    ``floor`` is the highest token the run has seen; the token handed out is larger. The run calls
    ``progress`` as it goes: without it for ``max_idle_s`` the renewals end, so a hung owner loses
    the lock instead of keeping it for ever.
    """

    def __init__(
        self,
        coord: Coordinator,
        incident_id: str,
        owner: str,
        ttl_ms: int,
        *,
        floor: int = 0,
        max_idle_s: float = 600.0,
        clock: Any = time.monotonic,
    ) -> None:
        self.coord = coord
        self.incident_id = incident_id
        # one owner name per lock object: two threads of a process are two owners
        self.owner = f"{owner}#{uuid.uuid4().hex[:8]}"
        self.ttl_ms = ttl_ms
        self.floor = floor
        self.max_idle_s = max_idle_s
        self._clock = clock
        self._last_progress = clock()
        self.fence: int | None = None
        self._held_until = float("inf")
        self.lost = _Lost(self)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def progress(self) -> None:
        self._last_progress = self._clock()

    def expired(self) -> bool:
        return self._clock() >= self._held_until

    def __enter__(self) -> IncidentLock:
        self._held_until = self._clock() + self.ttl_ms / 1000
        fence = self.coord.acquire(self.incident_id, self.owner, self.ttl_ms, self.floor)
        if fence is None:
            raise LockBusy(f"incident {self.incident_id} is being handled by another worker")
        self.fence = fence
        self._thread = threading.Thread(
            target=self._renew, daemon=True, name=f"lock-{self.incident_id}"
        )
        self._thread.start()
        return self

    def _renew(self) -> None:
        interval = max(self.ttl_ms / 3000, 0.05)
        wait = interval
        while not self._stop.wait(wait):
            started = self._clock()
            if self.expired() or started - self._last_progress > self.max_idle_s:
                self.lost.set()
                return
            try:
                if not self.coord.extend(self.incident_id, self.owner, self.ttl_ms):
                    self.lost.set()
                    return
                self._held_until = started + self.ttl_ms / 1000
                wait = interval
            except Exception:  # noqa: BLE001 - try again while the TTL still protects the run
                wait = min(interval, 1.0, max(self._held_until - self._clock(), 0.01))

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)
        try:
            self.coord.release(self.incident_id, self.owner)
        except Exception:  # noqa: BLE001 - the TTL frees it anyway
            pass


@contextmanager
def no_lock() -> Iterator[None]:
    yield
