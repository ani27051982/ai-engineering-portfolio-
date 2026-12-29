# Storage: the in-memory store (default) and the Postgres store (DATABASE_URL), same interface.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from llmobs.store.base import AlertRow, EvalPoint, EvalRow, LlmPoint, OutboxEvent, SpanRow, Store, TraceFilter
from llmobs.store.memory import MemoryStore


def open_store(database_url: str | None, schema: str = "public", migrate_first: bool = True) -> Store:
    """Postgres when a URL is given (migrated first unless told not to), memory otherwise."""
    if not database_url:
        return MemoryStore()
    from llmobs.store.migrate import migrate
    from llmobs.store.postgres import PostgresStore

    if migrate_first:
        migrate(database_url, schema)
    return PostgresStore(database_url, schema)


__all__ = [
    "AlertRow",
    "EvalPoint",
    "EvalRow",
    "LlmPoint",
    "MemoryStore",
    "OutboxEvent",
    "SpanRow",
    "Store",
    "TraceFilter",
    "open_store",
]
