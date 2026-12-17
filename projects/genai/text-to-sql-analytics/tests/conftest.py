# Pytest fixtures: offline environment, DuckDB warehouse, runtimes and Postgres
# integration schemas.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os
import uuid
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest

from sqlagent.cache import MemoryCache
from sqlagent.config import Settings
from sqlagent.executor import DuckDBExecutor
from sqlagent.retrieval import MemorySchemaIndex
from sqlagent.runtime import Runtime
from sqlagent.store.memory import MemoryAppStore
from sqlagent.warehouse.generator import generate
from sqlagent.warehouse.loader import load_duckdb

ROOT = Path(__file__).resolve().parent.parent
API_KEY = "test-key-all"
WEST_KEY = "test-key-west"

# Integration settings are read once, before the autouse fixture below clears them for
# the offline tests, so `pytest -m "postgres or redis or kafka"` still sees them.
DATABASE_URL = os.getenv("DATABASE_URL")
REDIS_URL = os.getenv("REDIS_URL")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")

_SERVICE_ENV = (
    "DATABASE_URL",
    "REDIS_URL",
    "KAFKA_BOOTSTRAP_SERVERS",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "LLM_PROVIDER",
    "EMBEDDINGS_PROVIDER",
    "SQLAGENT_API_KEYS",
    "DB_SCHEMA",
    "WAREHOUSE_BACKEND",
    "WAREHOUSE_PATH",
    "WAREHOUSE_DATABASE_URL",
    "KAFKA_SECURITY_PROTOCOL",
    "KAFKA_SASL_MECHANISM",
)


@pytest.fixture(autouse=True)
def _offline_env(monkeypatch):
    """Offline tests never reach a provider or a service configured in the shell."""
    for name in _SERVICE_ENV:
        monkeypatch.delenv(name, raising=False)


def unique(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:10]}"


@pytest.fixture(scope="session")
def warehouse_path(tmp_path_factory) -> Path:
    """The full-scale synthetic warehouse (seed 7), loaded once into a DuckDB file."""
    path = tmp_path_factory.mktemp("wh") / "retail.duckdb"
    load_duckdb(generate(seed=7, scale=1.0), path)
    return path


def offline_settings(warehouse: Path, **overrides) -> Settings:
    base = Settings.from_env({"WAREHOUSE_PATH": str(warehouse)})
    return replace(base, **overrides)


@pytest.fixture(scope="session")
def shared_executor(warehouse_path) -> DuckDBExecutor:
    return DuckDBExecutor(warehouse_path)


@pytest.fixture
def make_runtime(warehouse_path, shared_executor) -> Callable[..., Runtime]:
    def _make(**overrides) -> Runtime:
        generator = overrides.pop("generator", None)
        events = overrides.pop("events", None)
        settings = offline_settings(warehouse_path, **overrides)
        return Runtime.build(
            settings,
            cache=MemoryCache(),
            store=MemoryAppStore(),
            index=MemorySchemaIndex(),
            executor=shared_executor,
            generator=generator,
            events=events,
        )

    return _make


@pytest.fixture(scope="session")
def runtime(warehouse_path, shared_executor) -> Runtime:
    """One indexed stand-in runtime shared by read-only tests."""
    return Runtime.build(
        offline_settings(warehouse_path),
        cache=MemoryCache(),
        store=MemoryAppStore(),
        index=MemorySchemaIndex(),
        executor=shared_executor,
    )


@pytest.fixture(scope="session")
def pg_settings(tmp_path_factory):
    """Fresh application and warehouse schemas (scale 0.1) in DATABASE_URL, dropped afterwards."""
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not set")
    import psycopg

    from sqlagent.migrate import migrate
    from sqlagent.warehouse.loader import load_postgres

    suffix = uuid.uuid4().hex[:8]
    app_schema, wh_schema = f"it_app_{suffix}", f"it_wh_{suffix}"
    migrate(DATABASE_URL, app_schema, 384)
    wh = generate(seed=7, scale=0.1)
    load_postgres(wh, DATABASE_URL, wh_schema, "texttosql_reader", app_schema)
    duck = tmp_path_factory.mktemp("whsmall") / "small.duckdb"
    load_duckdb(wh, duck, wh_schema)
    settings = replace(
        Settings.from_env(
            {
                "DATABASE_URL": DATABASE_URL,
                "WAREHOUSE_BACKEND": "postgres",
                "DB_SCHEMA": app_schema,
                "WAREHOUSE_SCHEMA": wh_schema,
                "WAREHOUSE_PATH": str(duck),
            }
        ),
    )
    yield settings
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        for schema in (app_schema, wh_schema):
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
