# Author: Animesh Kumar Dubey

"""Fixtures for tests against real Postgres, Redis and Kafka.

Each test isolates itself: its own Postgres schema (dropped afterwards), its own Redis
key prefix (deleted afterwards) and its own Kafka topics and group ids (deleted
afterwards). The services are read from the environment captured in tests/conftest.py.
"""

from __future__ import annotations

import uuid
from urllib.parse import quote

import pytest

from app.config import GateConfig, Settings
from app.db import make_pool, migrate
from app.pg_registry import PostgresRegistry
from tests.conftest import INTEGRATION_ENV, MODEL_NAME


def _with_search_path(url: str, schema: str) -> str:
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}options={quote(f'-csearch_path={schema}')}"


@pytest.fixture
def pg_url():
    import psycopg

    base = INTEGRATION_ENV["DATABASE_URL"]
    schema = f"msg_test_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(base, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{schema}"')
    try:
        yield _with_search_path(base, schema)
    finally:
        with psycopg.connect(base, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA "{schema}" CASCADE')


@pytest.fixture
def pg_pool(pg_url):
    pool = make_pool(pg_url, max_size=4, application_name="model-serving-tests")
    migrate(pool)
    try:
        yield pool
    finally:
        pool.close()


@pytest.fixture
def redis_prefix():
    import redis

    prefix = f"msg:test-{uuid.uuid4().hex[:10]}:"
    yield prefix
    client = redis.Redis.from_url(INTEGRATION_ENV["REDIS_URL"])
    keys = list(client.scan_iter(match=f"{prefix}*"))
    if keys:
        client.delete(*keys)
    client.close()


@pytest.fixture
def pg_registry(pg_pool, models):
    """Same versions as the offline fixture: v1 baseline (production), v2 similar,
    v3 flipped, v4 broken."""
    reg = PostgresRegistry(pg_pool, MODEL_NAME, actor="tests")
    reg.register(models["baseline"], {"accuracy": 0.98}, {"class_weight": None}, "baseline")
    reg.register(models["similar"], {"accuracy": 0.98}, {"class_weight": "balanced"}, "similar")
    reg.register(models["flipped"], {}, {}, "flipped")
    reg.register(models["broken"], {}, {}, "broken")
    reg.set_production("v1")
    return reg


@pytest.fixture
def make_settings(tmp_path):
    def _make(replica: str, **overrides) -> Settings:
        base = dict(
            registry_dir=tmp_path / "unused-local-registry",
            model_name=MODEL_NAME,
            admin_token="test-admin-token",
            router_state_file=tmp_path / f"state-{replica}.json",
            gates=GateConfig(min_samples=20),
            replica_id=replica,
            db_migrate_on_start=False,
        )
        base.update(overrides)
        return Settings(**base)

    return _make
