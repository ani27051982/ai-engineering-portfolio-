# Author: Animesh Kumar Dubey

"""Run lock in Redis: two coordinators must not run the same suite on the same git sha at once.

    SET <prefix>lock:run:<suite>:<git_sha> <owner token> NX EX <ttl>

NX makes the acquire atomic; EX means a coordinator that dies releases the lock by itself after the TTL
(default 120 s). While the run is in progress a background thread extends the TTL every third of it, and
release deletes the key, both through Lua scripts that act only if the key still holds this owner's token,
so a coordinator whose lock expired can never extend or delete another coordinator's lock. The renewal ends
after MAX_HOLD_S: a coordinator that hangs must not keep its commit locked for good.
"""

from __future__ import annotations

import os
import socket
import threading
import time
import uuid
from typing import Any

MAX_HOLD_S = 6 * 3600

RELEASE_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) end
return 0
"""

EXTEND_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) end
return 0
"""


class RunLockHeld(RuntimeError):
    """Another coordinator holds the lock for this suite and git sha; the command exits 4."""


def lock_key(prefix: str, suite: str, git_sha: str) -> str:
    return f"{prefix}lock:run:{suite}:{git_sha}"


class RunLock:
    def __init__(self, client: Any, key: str, ttl_s: int = 120, owner: str | None = None):
        self.client, self.key, self.ttl_s = client, key, max(3, int(ttl_s))
        self.token = owner or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self._release = client.register_script(RELEASE_LUA)
        self._extend = client.register_script(EXTEND_LUA)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.lost = False

    def acquire(self) -> bool:
        return bool(self.client.set(self.key, self.token, nx=True, ex=self.ttl_s))

    def holder(self) -> tuple[str | None, int]:
        value, ttl = self.client.get(self.key), self.client.ttl(self.key)
        return (value.decode() if isinstance(value, bytes) else value), int(ttl)

    def extend(self) -> bool:
        return bool(self._extend(keys=[self.key], args=[self.token, self.ttl_s * 1000]))

    def release(self) -> bool:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(5)
        return bool(self._release(keys=[self.key], args=[self.token]))

    def start_renewal(self) -> None:
        ends = time.monotonic() + MAX_HOLD_S

        def renew() -> None:
            while not self._stop.wait(self.ttl_s / 3) and time.monotonic() < ends:
                try:
                    if not self.extend():
                        self.lost = True
                        return
                except Exception:  # Redis briefly unreachable: try again at the next interval
                    pass

        self._thread = threading.Thread(target=renew, name="evalh-run-lock", daemon=True)
        self._thread.start()

    def __enter__(self) -> RunLock:
        if not self.acquire():
            owner, ttl = self.holder()
            raise RunLockHeld(f"{self.key} is held by {owner or 'another coordinator'} (expires in {ttl} s)")
        self.start_renewal()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.release()
