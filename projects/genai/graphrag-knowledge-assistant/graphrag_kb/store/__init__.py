# Author: Animesh Kumar Dubey

"""Graph stores: in memory (with a JSON snapshot) or PostgreSQL with pgvector."""

from __future__ import annotations

from ..config import Settings
from .base import GraphStore
from .memory import MemoryStore


def open_store(settings: Settings) -> GraphStore:
    if settings.database_url:
        from .postgres import PostgresStore

        return PostgresStore(
            settings.database_url,
            schema=settings.db_schema,
            dim=settings.embedding_dim,
            pool_size=settings.db_pool_size,
        )
    return MemoryStore(settings.snapshot_path)


__all__ = ["GraphStore", "MemoryStore", "open_store"]
