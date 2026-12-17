# Persistence layer: the unit-of-work interface with an in-memory implementation (offline
# default) and a PostgreSQL implementation (system of record).
#
# Author: Animesh Kumar Dubey

"""Stores. ``build_store(settings)`` returns the Postgres store when DATABASE_URL is set,
otherwise the in-memory store."""

from __future__ import annotations

from typing import Any

from ..config import Settings
from .base import Store
from .memory import MemoryStore


def build_store(settings: Settings, clock: Any = None) -> Store:
    if settings.database_url:
        from .postgres import PostgresStore

        return PostgresStore.connect(settings)
    return MemoryStore()


__all__ = ["Store", "MemoryStore", "build_store"]
