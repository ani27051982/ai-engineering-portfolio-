# Pytest fixtures for the demo suite, trace builder, result comparison and
# Postgres and Redis environments.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os
from pathlib import Path

import pytest

from evalh.suite import load_suite
from evalh.trace import ToolCall, Trace

ROOT = Path(__file__).resolve().parents[1]
SUITE_PATH = ROOT / "suites" / "support_agent.yaml"
BASELINE_PATH = ROOT / "baselines" / "support_agent.json"


@pytest.fixture(scope="session")
def demo_suite():
    return load_suite(SUITE_PATH)


@pytest.fixture
def make_trace():
    def _make(output: str = "", calls: list[tuple[str, dict]] | None = None, **kw) -> Trace:
        return Trace(output=output, tool_calls=[ToolCall(n, a) for n, a in (calls or [])], **kw)

    return _make


def comparable(results: dict) -> dict:
    """A run without what legitimately differs between two runs: timestamps, latencies, transport details."""
    import copy

    r = copy.deepcopy(results)
    for key in ("created_at", "concurrency", "distributed"):
        r.pop(key, None)
    r["summary"].pop("latency_ms", None)
    for case in r["cases"]:
        case.pop("mean_latency_ms", None)
        for trial in case["trial_results"]:
            trial["trace"].pop("latency_ms", None)
            for check in trial["checks"]:
                if check["type"] == "max_latency_ms":
                    check.pop("reason", None)
    return r


# ---- integration fixtures (Postgres, Redis); each test module gets its own schema and key prefix ----

DATABASE_URL = os.environ.get("DATABASE_URL", "")
REDIS_URL = os.environ.get("REDIS_URL", "")


@pytest.fixture(scope="module")
def pg_env():
    """A schema of its own (evalh_it_<random>) in DATABASE_URL, migrated, dropped afterwards."""
    import uuid

    import psycopg
    from psycopg import sql

    from evalh.store.db import DbSettings
    from evalh.store.results_store import ResultsStore

    schema = f"evalh_it_{uuid.uuid4().hex[:8]}"
    env = {"DATABASE_URL": DATABASE_URL, "EVALH_DB_SCHEMA": schema, "LLM_PROVIDER": "stub"}
    store = ResultsStore.open(DbSettings.from_env(env))
    store.migrate()
    try:
        yield env, store
    finally:
        store.close()
        with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture(scope="module")
def redis_env():
    """REDIS_URL with a key prefix of its own (evalh-it-<random>:); every key under it is deleted afterwards."""
    import uuid

    import redis

    prefix = f"evalh-it-{uuid.uuid4().hex[:8]}:"
    client = redis.Redis.from_url(REDIS_URL)
    try:
        yield {"REDIS_URL": REDIS_URL, "EVALH_REDIS_PREFIX": prefix, "LLM_PROVIDER": "stub"}, client, prefix
    finally:
        keys = list(client.scan_iter(match=prefix + "*", count=500))
        if keys:
            client.unlink(*keys)
        client.close()
