# Author: Animesh Kumar Dubey

"""Telling an outage of a store from a request that can never succeed.

The worker waits out an outage (PostgreSQL or Redis unreachable, restarting, timing out) without
using up an attempt and without sending the alert to the dead letter topic, and a run that meets
one is left ``running`` for recovery. Everything else (a value the database refuses, a bug) is
about the record or the run itself and would fail again however long one waits.
"""

from __future__ import annotations


def is_outage(exc: BaseException) -> bool:
    if isinstance(exc, (ConnectionError, TimeoutError)):  # sockets; subclasses of OSError
        return True
    module = type(exc).__module__.partition(".")[0]
    if module == "redis":
        import redis

        return isinstance(exc, redis.exceptions.RedisError)
    if module in {"psycopg", "psycopg_pool"}:
        import psycopg

        # A value the database refuses is the record's fault: wrong type, NUL character, broken
        # constraint, row too large. Anything else says that the database cannot work right now
        # (no connection, timeout, deadlock, read-only after a failover, migration not applied).
        record_at_fault = (
            psycopg.DataError,
            psycopg.IntegrityError,
            psycopg.errors.ProgramLimitExceeded,
        )
        return isinstance(exc, psycopg.Error) and not isinstance(exc, record_at_fault)
    return False
