# Author: Animesh Kumar Dubey

"""A small fixed-size PostgreSQL connection pool (psycopg-pool is not a dependency).

Connections are opened lazily up to ``size`` and handed out through a queue; a broken
connection, or one returned in the middle of a transaction, is discarded and replaced.
``sslmode`` and other options come from the connection string, as libpq reads them.
"""

from __future__ import annotations

import queue
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager

import psycopg


class Pool:
    def __init__(self, conninfo: str, size: int = 4, setup: Callable[[psycopg.Connection], None] | None = None) -> None:
        self.conninfo = conninfo
        self.size = max(1, size)
        self.setup = setup
        self._idle: queue.LifoQueue[psycopg.Connection] = queue.LifoQueue()
        self._opened = 0
        self._lock = threading.Lock()
        self._closed = False

    def _open(self) -> psycopg.Connection:
        conn = psycopg.connect(self.conninfo, autocommit=True)
        if self.setup is not None:
            self.setup(conn)
        return conn

    @contextmanager
    def connection(self, timeout: float = 30.0) -> Iterator[psycopg.Connection]:
        if self._closed:
            raise RuntimeError("the pool is closed")
        conn: psycopg.Connection | None = None
        try:
            conn = self._idle.get_nowait()
        except queue.Empty:
            with self._lock:
                can_open = self._opened < self.size
                if can_open:
                    self._opened += 1
            if can_open:
                try:
                    conn = self._open()
                except Exception:
                    with self._lock:
                        self._opened -= 1
                    raise
            else:
                conn = self._idle.get(timeout=timeout)
        assert conn is not None
        try:
            yield conn
        except BaseException:
            if conn.closed or conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                self._discard(conn)
                conn = None
            raise
        finally:
            if conn is not None:
                if conn.closed or conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                    self._discard(conn)
                else:
                    self._idle.put(conn)

    def _discard(self, conn: psycopg.Connection) -> None:
        try:
            conn.close()
        finally:
            with self._lock:
                self._opened -= 1

    def close(self) -> None:
        self._closed = True
        while True:
            try:
                self._idle.get_nowait().close()
            except queue.Empty:
                break
