# Author: Animesh Kumar Dubey

"""A few threads of their own for shadow and mirror scoring.

They are not the threads that answer callers, so a slow candidate cannot make a caller or a
health check wait. When it falls behind, the queue fills up and further copies are dropped and
counted. The threads share the process: a candidate that burns CPU still takes CPU time.
"""

from __future__ import annotations

import logging
import queue
import threading
import time
from collections.abc import Callable

logger = logging.getLogger(__name__)

STUCK_AFTER_S = 10.0  # copies are waiting and none was finished for so long: the model hangs


class MirrorPool:
    def __init__(self, workers: int = 4, queue_size: int = 200) -> None:
        self.workers = workers
        self._queue: queue.Queue[Callable[[], None]] = queue.Queue(maxsize=queue_size)
        self._changed = threading.Condition()
        self._accepted = self._finished = 0
        self._progress = 0.0  # when a copy was last finished, or the first one began to wait
        self._started = self._closed = False

    def submit(self, task: Callable[[], None]) -> bool:
        """Queue one copy and return at once. False: no room, the copy is dropped."""
        with self._changed:
            if self._closed:
                return False
            if not self._started:
                self._started = True
                for i in range(self.workers):
                    # daemon: a model that hangs must not keep the process from ending
                    threading.Thread(target=self._work, name=f"mirror-{i}", daemon=True).start()
            try:
                self._queue.put_nowait(task)
            except queue.Full:
                return False
            if self._accepted == self._finished:
                self._progress = time.monotonic()
            self._accepted += 1
            return True

    def stuck(self) -> bool:
        """True when every thread hangs, and not only when there is too much to do."""
        with self._changed:
            return (self._accepted > self._finished
                    and time.monotonic() - self._progress > STUCK_AFTER_S)

    def _work(self) -> None:
        while True:
            task = self._queue.get()
            try:
                task()
            except Exception:  # noqa: BLE001 - keep the thread
                logger.exception("mirror scoring failed")
            finally:
                with self._changed:
                    self._finished += 1
                    self._progress = time.monotonic()
                    self._changed.notify_all()

    def wait(self, timeout_s: float) -> bool:
        """Wait until as many copies are finished as were accepted before this call."""
        with self._changed:
            goal = self._accepted
            return self._changed.wait_for(lambda: self._finished >= goal, timeout_s)

    def close(self, timeout_s: float = 5.0) -> int:
        """Accept no more and give the queued copies ``timeout_s``; returns how many are left."""
        with self._changed:
            self._closed = True
        self.wait(timeout_s)
        with self._changed:
            return self._accepted - self._finished
