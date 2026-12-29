# Author: Animesh Kumar Dubey

"""Telling an outage of the database from data that it can never accept.

An outage is waited out; data that the database refuses would fail again however long one
waits, so that row is put aside (dead-letter topic, or dropped and counted).
"""

from __future__ import annotations


def is_rejection(exc: BaseException) -> bool:
    """The row is at fault: wrong type, NUL character, half a surrogate pair, broken
    constraint, row too large."""
    import psycopg

    return isinstance(exc, (psycopg.DataError, psycopg.IntegrityError, UnicodeError,
                            psycopg.errors.ProgramLimitExceeded))


def is_outage(exc: BaseException) -> bool:
    """The database cannot work right now: no connection, timeout, deadlock, read-only after
    a failover, a migration that is not applied yet."""
    import psycopg

    if isinstance(exc, (ConnectionError, TimeoutError)):
        return True
    return isinstance(exc, psycopg.Error) and not is_rejection(exc)
