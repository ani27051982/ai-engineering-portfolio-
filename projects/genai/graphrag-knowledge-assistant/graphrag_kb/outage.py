# Author: Animesh Kumar Dubey

"""Tells an outage (wait and try again) from an error of the record in hand (retrying does
not help)."""

from __future__ import annotations

import psycopg

from .llm.base import LLMError

# SQLSTATE classes and codes that mean "the database cannot serve now": connection errors,
# transaction rollbacks (deadlock, serialization), no free connections or disk, a shutdown or
# recovery, a lock wait that ran out, and a primary that became a read-only replica.
_STATE_CLASSES = ("08", "40", "53", "57P")
_STATES = {"55P03", "25006"}


def is_model_outage(exc: BaseException) -> bool:
    """The model provider did not answer, or answered HTTP 429 or 5xx through all retries, or
    refused the API key."""
    return isinstance(exc, LLMError) and exc.transient


def is_store_outage(exc: BaseException) -> bool:
    """The database (or the network) is away. A statement that is too large or runs into its
    timeout is not: it would fail again."""
    if isinstance(exc, psycopg.Error):
        if exc.sqlstate:
            return exc.sqlstate.startswith(_STATE_CLASSES) or exc.sqlstate in _STATES
        return isinstance(exc, psycopg.OperationalError)
    return isinstance(exc, ConnectionError)


def is_outage(exc: BaseException) -> bool:
    return is_store_outage(exc) or is_model_outage(exc)
