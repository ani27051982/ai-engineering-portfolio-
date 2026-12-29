# Fixtures for tests against the real Postgres, Redis and Kafka. Each test isolates itself:
# its own Postgres schema (dropped afterwards), its own Redis key prefix (deleted
# afterwards) and its own Kafka topic prefix and group (topics deleted afterwards).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import contextlib
import uuid
from datetime import timedelta
from urllib.parse import quote

import pytest
from fastapi.testclient import TestClient

from ledger.api import build_runtime, create_app
from ledger.config import Settings
from ledger.ids import IdGenerator, TickingClock
from ledger.store.postgres import PostgresStore
from tests.conftest import INTEGRATION_ENV, T0, Api
from tests.realm import ROLES, Realm, bearer

# With a real database the API insists on sign-in, so these tests sign in: as somebody with
# every person's role, unless a test says otherwise.
REALM = Realm()


def _with_search_path(url: str, schema: str) -> str:
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}options={quote(f'-csearch_path={schema}')}"


@pytest.fixture
def pg_url():
    import psycopg

    base = INTEGRATION_ENV["DATABASE_URL"]
    schema = f"ledger_it_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(base, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{schema}"')
    try:
        yield _with_search_path(base, schema)
    finally:
        with psycopg.connect(base, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA "{schema}" CASCADE')


@pytest.fixture
def redis_prefix():
    import redis

    prefix = f"ledger-py:it-{uuid.uuid4().hex[:10]}:"
    yield prefix
    client = redis.Redis.from_url(INTEGRATION_ENV["REDIS_URL"])
    keys = list(client.scan_iter(match=f"{prefix}*"))
    if keys:
        client.delete(*keys)
    client.close()


@pytest.fixture
def kafka_prefix():
    prefix = f"ledger-py.it-{uuid.uuid4().hex[:8]}"
    yield prefix
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": INTEGRATION_ENV["KAFKA_BOOTSTRAP_SERVERS"]})
    topics = [t for t in admin.list_topics(timeout=10).topics if t.startswith(prefix)]
    if topics:
        for future in admin.delete_topics(topics, operation_timeout=15).values():
            with contextlib.suppress(Exception):  # best effort cleanup
                future.result(15)


def pg_settings(pg_url: str, **extra) -> Settings:
    return Settings(
        database_url=pg_url,
        db_pool_max=24,
        outbox_relay_enabled=False,
        replica_id="it",
        sign_in=REALM.sign_in,
        **extra,
    )


def signed_in(runtime, **client) -> TestClient:
    everything = REALM.person("ivy", *[role for role in ROLES if role != "merchant"])
    return TestClient(create_app(runtime, start_relay=False), headers=bearer(everything), **client)


@pytest.fixture
def pg_runtime(pg_url):
    settings = pg_settings(pg_url)
    rt = build_runtime(settings, store=PostgresStore.connect(settings))
    yield rt
    rt.store.close()


@pytest.fixture
def pg_api(pg_runtime) -> Api:
    return Api(signed_in(pg_runtime, raise_server_exceptions=False), pg_runtime)


def seeded_pg_runtime(pg_url: str, seed: int, step_ms: int = 250, epoch=None):
    """A Postgres runtime with the same seeded ids and ticking clock as the demo."""
    from ledger.demo import DEMO_EPOCH

    settings = pg_settings(pg_url)
    return build_runtime(
        settings,
        store=PostgresStore.connect(settings),
        ids=IdGenerator(seed),
        clock=TickingClock(epoch or DEMO_EPOCH, timedelta(milliseconds=step_ms)),
    )


__all__ = ["T0", "seeded_pg_runtime", "pg_settings", "signed_in"]
