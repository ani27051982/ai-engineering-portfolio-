# Author: Animesh Kumar Dubey

"""A small fixed-size PostgreSQL connection pool (psycopg-pool is not a dependency).

Connections are opened lazily up to ``size`` and handed out through a queue; a broken
connection, or one returned in the middle of a transaction, is discarded and replaced.
``sslmode`` and other options come from the connection string, as libpq reads them; the
timeouts below are added when the string names none, so a database host that vanishes
without closing its connections costs seconds, not the operating system's hours.
"""

from __future__ import annotations

import queue
import select
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

TIMEOUTS = {
    "connect_timeout": 3,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
    "tcp_user_timeout": 30_000,
}


class PoolTimeout(RuntimeError):
    """Every connection stayed busy for the whole wait."""


def with_timeouts(conninfo: str) -> str:
    given = conninfo_to_dict(conninfo)
    return make_conninfo(conninfo, **{k: v for k, v in TIMEOUTS.items() if k not in given})


# SQLSTATE classes in which the statement or its data is at fault: data exceptions, integrity
# violations and program limits (a value too long for an index).
_STATEMENT_FAULTS = ("22", "23", "54")


def is_outage(exc: BaseException) -> bool:
    """The database could not do its work now (unreachable, shutting down, out of connections,
    timed out, not migrated yet, a standby), as opposed to refusing this record."""
    if isinstance(exc, PoolTimeout | ConnectionError | TimeoutError):
        return True
    if not isinstance(exc, psycopg.Error):
        return False
    if exc.sqlstate is None:  # raised by the client: no connection, or a value it cannot send
        return isinstance(exc, psycopg.OperationalError | psycopg.InterfaceError)
    return exc.sqlstate[:2] not in _STATEMENT_FAULTS and exc.sqlstate[:2] != "XX"


class Pool:
    def __init__(self, conninfo: str, size: int = 4, setup: Callable[[psycopg.Connection], None] | None = None) -> None:
        self.conninfo = with_timeouts(conninfo)
        self.size = max(1, size)
        self.setup = setup
        # None wakes a waiter: a connection was discarded, so there is room to open one
        self._idle: queue.LifoQueue[psycopg.Connection | None] = queue.LifoQueue()
        self._opened = 0
        self._lock = threading.Lock()
        self._closed = False

    def _open(self) -> psycopg.Connection:
        conn = psycopg.connect(self.conninfo, autocommit=True)
        try:
            if self.setup is not None:
                self.setup(conn)
        except BaseException:
            conn.close()
            raise
        return conn

    @contextmanager
    def connection(self, timeout: float = 10.0) -> Iterator[psycopg.Connection]:
        if self._closed:
            raise RuntimeError("the pool is closed")
        conn = self._take(timeout)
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

    def _take(self, timeout: float) -> psycopg.Connection:
        while True:
            try:
                conn = self._idle.get_nowait()
            except queue.Empty:
                with self._lock:
                    can_open = self._opened < self.size
                    if can_open:
                        self._opened += 1
                if can_open:
                    try:
                        return self._open()
                    except BaseException:
                        with self._lock:
                            self._opened -= 1
                        raise
                try:
                    conn = self._idle.get(timeout=timeout)
                except queue.Empty:
                    raise PoolTimeout(f"no database connection was free within {timeout:g} s") from None
            if conn is None:
                continue
            if _hung_up(conn):  # the server restarted while the connection was idle
                self._discard(conn)
                continue
            return conn

    def _discard(self, conn: psycopg.Connection) -> None:
        try:
            conn.close()
        finally:
            with self._lock:
                self._opened -= 1
            self._idle.put(None)

    def close(self) -> None:
        self._closed = True
        while True:
            try:
                conn = self._idle.get_nowait()
            except queue.Empty:
                break
            if conn is not None:
                conn.close()


def _hung_up(conn: psycopg.Connection) -> bool:
    """An idle connection with something to read has been closed by the server (or is about to be)."""
    if conn.closed:
        return True
    poller = select.poll()  # select() cannot watch descriptors above 1023
    poller.register(conn.fileno(), select.POLLIN)
    return bool(poller.poll(0))
