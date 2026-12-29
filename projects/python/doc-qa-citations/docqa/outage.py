# Author: Animesh Kumar Dubey

"""Telling an outage of the database from data that it will never accept.

The worker waits out an outage (unreachable, locked, restarting, timing out, not migrated yet)
without using up an attempt and without dead-lettering a good record, and the API answers 503.
Everything else (a value the database refuses, a bug) would fail again however long one waits.
"""

from __future__ import annotations

import sqlite3

# SQLSTATE classes in which the statement or its data is at fault: data exceptions, integrity
# violations and program limits (a value too long for an index). XX is an internal error.
_RECORD_FAULTS = ("22", "23", "54", "XX")
_SQLITE_RECORD_FAULTS = (sqlite3.DataError, sqlite3.IntegrityError, sqlite3.InterfaceError,
                         sqlite3.NotSupportedError, sqlite3.ProgrammingError)


def is_outage(exc: BaseException) -> bool:
    if isinstance(exc, sqlite3.Error):
        return not isinstance(exc, _SQLITE_RECORD_FAULTS)
    try:
        import psycopg
    except ImportError:  # pragma: no cover - psycopg is in requirements.txt
        return False
    if not isinstance(exc, psycopg.Error):
        return False
    if exc.sqlstate is None:  # raised by the client: no connection, or a value it cannot send
        return isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError))
    return exc.sqlstate[:2] not in _RECORD_FAULTS


def is_slow_statement(exc: BaseException) -> bool:
    """A statement ended by statement_timeout. The API reports it like an outage, but the text
    itself can be the cause (to_tsvector needs minutes for a long "a_a_a_..."), so a worker must
    not wait for it for ever. Waiting for a lock ends earlier, with an error of its own."""
    return getattr(exc, "sqlstate", None) == "57014"
