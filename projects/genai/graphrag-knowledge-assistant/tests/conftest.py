# Pytest fixtures: offline settings, an indexed in-memory runtime, API test
# clients and Postgres schemas.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os
import uuid
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from graphrag_kb.api import create_app
from graphrag_kb.cache import MemoryCache
from graphrag_kb.config import Settings
from graphrag_kb.indexer import load_corpus
from graphrag_kb.runtime import Runtime, build_runtime
from graphrag_kb.store.memory import MemoryStore

ROOT = Path(__file__).resolve().parent.parent
CORPUS = ROOT / "data" / "corpus"
QUESTIONS = ROOT / "data" / "eval" / "questions.jsonl"
API_KEY = "test-api-key"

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
    "KG_API_KEYS",
    "KG_SNAPSHOT",
    "DB_SCHEMA",
)


@pytest.fixture(autouse=True)
def _offline_env(monkeypatch):
    """Offline tests never reach a provider or a service configured in the shell."""
    for name in _SERVICE_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("KG_EVAL_REPORT", "")  # `eval` writes there by default: not into the repository


def offline_settings(**overrides) -> Settings:
    return replace(Settings.from_env({"KG_SNAPSHOT": ""}), **overrides)


def corpus_docs():
    return load_corpus(CORPUS)


@pytest.fixture(scope="session")
def indexed() -> Runtime:
    """The synthetic corpus indexed once, in memory, with the stand-ins."""
    rt = build_runtime(offline_settings(), store=MemoryStore(), cache=MemoryCache())
    rt.indexer.index(corpus_docs())
    return rt


@pytest.fixture
def fresh_runtime() -> Callable[..., Runtime]:
    def _make(**overrides) -> Runtime:
        return build_runtime(offline_settings(**overrides), store=MemoryStore(), cache=MemoryCache())

    return _make


@pytest.fixture
def make_client(fresh_runtime) -> Callable[..., TestClient]:
    def _make(api_keys: tuple[str, ...] = (API_KEY,), index: bool = True, publisher=None, **overrides) -> TestClient:
        rt = fresh_runtime(api_keys=api_keys, **overrides)
        if index:
            rt.indexer.index(corpus_docs())
        return TestClient(create_app(rt, publisher=publisher))

    return _make


def unique(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:10]}"


@pytest.fixture
def pg_schema():
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not set")
    from graphrag_kb.migrate import migrate

    schema = unique("kg_test")
    migrate(DATABASE_URL, schema, 384)
    yield schema
    import psycopg
    from psycopg import sql

    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def pg_store(pg_schema):
    from graphrag_kb.store.postgres import PostgresStore

    store = PostgresStore(DATABASE_URL, schema=pg_schema, pool_size=4)
    yield store
    store.close()
