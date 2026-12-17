# Shared pytest fixtures: settings with no services, the shared config, a fresh in-memory platform,
# an API client, span builders, and the integration switches (skipped unless the services are set).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os
import uuid
from pathlib import Path
from typing import Any

import pytest

from llmobs.config import SharedConfig, load_dataset
from llmobs.platform import Platform
from llmobs.settings import Settings

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
GOLDEN = FIXTURES / "golden"

DATABASE_URL = os.environ.get("DATABASE_URL", "")
REDIS_URL = os.environ.get("REDIS_URL", "")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "")


@pytest.fixture(scope="session")
def settings() -> Settings:
    """Settings as if no environment variable were set: memory store, no Redis, no Kafka."""
    return Settings.from_env({})


@pytest.fixture(scope="session")
def shared(settings: Settings) -> SharedConfig:
    return SharedConfig.load(settings.paths)


@pytest.fixture(scope="session")
def items(settings: Settings):
    return load_dataset(settings.paths.dataset)


@pytest.fixture
def platform(settings: Settings, shared: SharedConfig) -> Platform:
    return Platform.build(settings, shared=shared)


@pytest.fixture
def client(platform: Platform):
    from fastapi.testclient import TestClient

    from llmobs.api import create_app

    with TestClient(create_app(platform)) as c:
        yield c


DAY_NS = 1_796_083_200 * 1_000_000_000  # 2026-12-01T00:00:00Z


def make_span(
    trace_id: str = "a" * 32,
    span_id: str = "b" * 16,
    *,
    parent: str | None = None,
    kind: str = "llm",
    start_ms: float = 0,
    duration_ms: float = 100,
    status: str = "OK",
    route: str | None = "support.answer",
    app: str | None = "support-bot",
    model: str = "standin-pro",
    completion: str = "Your order shipped.",
    tokens: tuple[int, int] = (100, 20),
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    start = DAY_NS + int(start_ms * 1_000_000)
    attrs: dict[str, Any] = {}
    if app:
        attrs["app.name"] = app
    if route:
        attrs["app.route"] = route
    if kind == "llm":
        attrs.update(
            {
                "gen_ai.system": "standin",
                "gen_ai.operation.name": "chat",
                "gen_ai.request.model": model,
                "gen_ai.prompt": "Customer: where is my order?",
                "gen_ai.completion": completion,
            }
        )
        if status != "ERROR":
            attrs["gen_ai.usage.input_tokens"], attrs["gen_ai.usage.output_tokens"] = tokens
    attrs.update(extra or {})
    return {
        "trace_id": trace_id,
        "span_id": span_id,
        "parent_span_id": parent,
        "name": f"{kind} span",
        "kind": kind,
        "start_time_unix_nano": start,
        "end_time_unix_nano": start + int(duration_ms * 1_000_000),
        "status": {"code": status},
        "attributes": attrs,
    }


def hex_id(n: int, width: int) -> str:
    return format(n, "x").rjust(width, "0")


def unique(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


needs_postgres = pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL not set")
needs_redis = pytest.mark.skipif(not REDIS_URL, reason="REDIS_URL not set")
needs_kafka = pytest.mark.skipif(not KAFKA, reason="KAFKA_BOOTSTRAP_SERVERS not set")
