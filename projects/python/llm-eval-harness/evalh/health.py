# Author: Animesh Kumar Dubey

"""Liveness for the long-running processes (Kafka workers and the results sink).

Nothing in this project listens on a port, so the processes report liveness through a heartbeat file:
when EVALH_HEARTBEAT_FILE is set, the main loop touches it at most every few seconds, and
`python -m evalh healthcheck` (the Docker HEALTHCHECK and the Kubernetes exec probes) checks its age.
A one-shot command (a coordinator run, `migrate`, `topics`) has no heartbeat file configured and is
reported healthy.
"""

from __future__ import annotations

import os
import time
from collections.abc import Mapping
from pathlib import Path


class Heartbeat:
    def __init__(self, path: str | None, every_s: float = 5.0):
        self.path = Path(path) if path else None
        self.every_s = every_s
        self._last = 0.0

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Heartbeat:
        return cls(env.get("EVALH_HEARTBEAT_FILE") or None)

    def beat(self, force: bool = False) -> None:
        if self.path is None:
            return
        now = time.monotonic()
        if force or now - self._last >= self.every_s:
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                self.path.write_text(f"{time.time():.0f}\n", encoding="utf-8")
                self._last = now
            except OSError:  # liveness reporting must never stop the process
                pass


def check(env: Mapping[str, str], max_age_s: float) -> tuple[bool, str]:
    path = env.get("EVALH_HEARTBEAT_FILE")
    if not path:
        return True, "ok: no heartbeat file configured (one-shot command)"
    try:
        age = time.time() - os.stat(path).st_mtime
    except FileNotFoundError:
        return False, f"unhealthy: {path} does not exist yet"
    if age > max_age_s:
        return False, f"unhealthy: last heartbeat {age:.0f} s ago (limit {max_age_s:.0f} s)"
    return True, f"ok: last heartbeat {age:.0f} s ago"
