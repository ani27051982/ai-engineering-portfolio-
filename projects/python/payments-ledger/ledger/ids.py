# Id and clock providers. Production uses random UUIDs and the wall clock; the golden
# regression tests inject a seeded generator and a fixed, ticking clock so every id and
# timestamp in a run is reproducible.
#
# Author: Animesh Kumar Dubey

"""Injectable sources of ids and time."""

from __future__ import annotations

import random
import threading
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(UTC)


class IdGenerator:
    """Random version 4 UUIDs, or reproducible ones from a seed."""

    def __init__(self, seed: int | None = None) -> None:
        self._rng = random.Random(seed) if seed is not None else None
        self._lock = threading.Lock()

    def new(self) -> str:
        if self._rng is None:
            return str(uuid.uuid4())
        with self._lock:
            return str(uuid.UUID(int=self._rng.getrandbits(128), version=4))


class TickingClock:
    """A deterministic clock: starts at ``start`` and advances ``step`` on every call."""

    def __init__(self, start: datetime, step: timedelta = timedelta(milliseconds=1)) -> None:
        self._now = start
        self._step = step
        self._lock = threading.Lock()

    def __call__(self) -> datetime:
        with self._lock:
            current = self._now
            self._now += self._step
            return current

    def advance(self, delta: timedelta) -> None:
        with self._lock:
            self._now += delta
