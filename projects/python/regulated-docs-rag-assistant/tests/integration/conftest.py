# Fixtures for the integration tests: settings pointing at the real services from the
# environment, a throwaway Postgres schema and a unique Kafka topic prefix per test session.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os
import uuid

import pytest

from regrag.config import KafkaSettings, Settings

RUN = uuid.uuid4().hex[:8]


@pytest.fixture(scope="session")
def pg_url() -> str:
    return os.environ["DATABASE_URL"]


@pytest.fixture
def pg_schema(pg_url):
    """A fresh schema per test, dropped afterwards, so tests never see each other's rows."""
    import psycopg

    schema = f"it_{RUN}_{uuid.uuid4().hex[:6]}"
    yield schema
    with psycopg.connect(pg_url, autocommit=True) as conn:
        conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        conn.execute(f'DROP SCHEMA IF EXISTS "{schema}_eval" CASCADE')


def kafka_settings(**changes) -> KafkaSettings:
    base = KafkaSettings(bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", ""),
                         topic_prefix=f"regrag-py-it-{RUN}", stats_group=f"regrag-py-it-{RUN}-stats",
                         partitions=1, retry_backoff_ms=50, retry_backoff_max_ms=100)
    return KafkaSettings(**{**base.__dict__, **changes})


def pg_settings(url: str, schema: str, **changes) -> Settings:
    return Settings(database_url=url, db_schema=schema, kafka=KafkaSettings()).with_(**changes).validate()
