# Pytest fixtures: offline settings, an ingested sample corpus, API clients,
# Postgres schemas and Redis.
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

from docqa.api import create_app
from docqa.config import Settings
from docqa.embeddings import HashingEmbedder
from docqa.service import DocQA
from docqa.store import Store

ROOT = Path(__file__).resolve().parent.parent
SAMPLE_DIR = ROOT / "data" / "sample"
QUERIES = ROOT / "data" / "eval" / "queries.jsonl"
API_KEY = "test-api-key"


def make_settings(tmp_path: Path, **overrides) -> Settings:
    """Offline settings that ignore any provider keys in the environment."""
    base = Settings(db_path=tmp_path / "docqa.db", llm_provider="stub",
                    embeddings_provider="hashing")
    return replace(base, **overrides)


class OtherEmbedder(HashingEmbedder):
    """Another model: other vector length, other name."""

    def __init__(self, dim: int = 64) -> None:
        super().__init__(dim)
        self.name = f"other-test-embedder-{dim}"


@pytest.fixture(scope="session")
def sample_qa(tmp_path_factory) -> DocQA:
    """The bundled sample corpus ingested once into a session wide store."""
    tmp = tmp_path_factory.mktemp("sample")
    qa = DocQA(make_settings(tmp), embedder=HashingEmbedder())
    results = qa.ingest_paths([SAMPLE_DIR])
    assert all(r.error is None for r in results)
    return qa


@pytest.fixture
def qa(tmp_path) -> DocQA:
    return DocQA(make_settings(tmp_path))


@pytest.fixture
def make_client(tmp_path) -> Callable[..., TestClient]:
    def _make(api_key: str | None = API_KEY, ingest_sample: bool = False, cache=None,
              **overrides) -> TestClient:
        settings = make_settings(tmp_path, api_key=api_key, **overrides)
        qa = DocQA(settings, store=Store(settings.db_path), cache=cache)
        if ingest_sample:
            qa.ingest_paths([SAMPLE_DIR])
        return TestClient(create_app(settings, qa))

    return _make


# PostgreSQL and Redis (integration tests; skipped unless DATABASE_URL / REDIS_URL are set)

DATABASE_URL = os.getenv("DATABASE_URL")
REDIS_URL = os.getenv("REDIS_URL")


def new_schema() -> str:
    return f"docqa_test_{uuid.uuid4().hex[:10]}"


def drop_schema(schema: str) -> None:
    import psycopg
    from psycopg import sql

    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def pg_schema():
    """A schema of its own for one test, dropped afterwards (the database is shared)."""
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not set")
    schema = new_schema()
    yield schema
    drop_schema(schema)


def pg_settings(tmp_path: Path, schema: str, **overrides) -> Settings:
    return make_settings(tmp_path, database_url=DATABASE_URL, db_schema=schema,
                         db_pool_max=4, **overrides)


@pytest.fixture(scope="session")
def pg_sample_qa(tmp_path_factory):
    """The sample corpus ingested once into Postgres, in a schema of its own."""
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not set")
    schema = new_schema()
    qa = DocQA(pg_settings(tmp_path_factory.mktemp("pg"), schema), embedder=HashingEmbedder())
    results = qa.ingest_paths([SAMPLE_DIR])
    assert all(r.error is None for r in results)
    yield qa
    qa.close()
    drop_schema(schema)


@pytest.fixture
def redis_cache():
    """A RedisCache with a key prefix of its own, whose keys are deleted afterwards."""
    if not REDIS_URL:
        pytest.skip("REDIS_URL is not set")
    from docqa.cache import RedisCache

    cache = RedisCache.from_url(REDIS_URL, prefix=f"docqa:test:{uuid.uuid4().hex[:10]}:")
    assert cache.ping(), f"no Redis at {REDIS_URL}"
    yield cache
    cache.delete_prefix()


_SERVICE_MARKERS = {"postgres", "redis", "kafka"}


@pytest.fixture(autouse=True)
def _offline_unless_marked(request, monkeypatch):
    """Offline tests stay offline even when DATABASE_URL or REDIS_URL is exported for the
    integration tests: code that reads Settings.from_env() (the CLI) must see neither."""
    if not _SERVICE_MARKERS & {m.name for m in request.node.iter_markers()}:
        monkeypatch.delenv("DATABASE_URL", raising=False)
        monkeypatch.delenv("REDIS_URL", raising=False)
