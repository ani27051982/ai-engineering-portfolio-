# Shared fixtures: offline settings, one assistant built from the committed corpus, an HTTP
# test client, and the rule that skips integration tests whose service variable is not set.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import logging
import os
from pathlib import Path

import pytest

from regrag.assistant import Assistant
from regrag.config import PROJECT_ROOT, KafkaSettings, Settings
from regrag.store import MemoryStore

ROOT = PROJECT_ROOT
CORPUS = ROOT / "data" / "corpus"
GOLDEN = ROOT / "data" / "eval" / "golden.jsonl"
FIXTURES = Path(__file__).parent / "fixtures"

_SERVICE_ENV = {"postgres": "DATABASE_URL", "redis": "REDIS_URL", "kafka": "KAFKA_BOOTSTRAP_SERVERS"}


def pytest_collection_modifyitems(config, items):
    for item in items:
        for marker, env in _SERVICE_ENV.items():
            if marker in item.keywords and not os.getenv(env):
                item.add_marker(pytest.mark.skip(reason=f"{env} is not set"))


@pytest.fixture(autouse=True)
def _quiet_logs():
    logging.getLogger("regrag").setLevel(logging.WARNING)
    yield


def offline_settings(**changes) -> Settings:
    """Settings with every service off, independent of the caller's environment."""
    base = Settings(kafka=KafkaSettings())
    return base.with_(**changes).validate() if changes else base.validate()


@pytest.fixture(scope="session")
def settings() -> Settings:
    return offline_settings()


@pytest.fixture(scope="session")
def assistant(settings) -> Assistant:
    """Shared, read mostly: tests that write (uploads) build their own."""
    a = Assistant(settings, store=MemoryStore())
    a.ingest_folder()
    return a


@pytest.fixture
def fresh_assistant(settings) -> Assistant:
    a = Assistant(settings, store=MemoryStore())
    a.ingest_folder()
    return a


@pytest.fixture
def client(fresh_assistant):
    from fastapi.testclient import TestClient

    from regrag.api import create_app

    with TestClient(create_app(fresh_assistant)) as c:
        yield c
