# Pytest fixtures: settings, in-memory platform, scripted model, Postgres
# schemas and a Redis coordinator.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Callable
from typing import Any

import pytest

from incident_agents.config import Settings
from incident_agents.coord.coordination import MemoryCoordinator
from incident_agents.events.bus import MemoryBus, Schemas
from incident_agents.llm.base import Message, ModelReply, ToolCall, ToolSpec, Usage
from incident_agents.llm.standin import Conversation, StandInModel
from incident_agents.models import IncidentState
from incident_agents.service import IncidentService, Platform
from incident_agents.store.base import MemoryStore

DATABASE_URL = os.getenv("DATABASE_URL")
REDIS_URL = os.getenv("REDIS_URL")
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS")


def make_settings(**overrides: Any) -> Settings:
    """Offline settings that ignore whatever is in the environment."""
    return Settings().with_(**overrides)


@pytest.fixture(scope="session")
def base_platform() -> Platform:
    """Knowledge and scenarios are loaded once; each test gets fresh state via ``make_platform``."""
    return Platform.from_settings(
        make_settings(),
        store=MemoryStore(),
        coord=MemoryCoordinator(),
    )


@pytest.fixture
def make_platform(base_platform: Platform) -> Callable[..., Platform]:
    from dataclasses import replace

    from incident_agents.policy.engine import PolicyEngine

    def _make(model: Any = None, **overrides: Any) -> Platform:
        settings = make_settings(**overrides)
        coord = MemoryCoordinator()
        bus = MemoryBus(settings, base_platform.schemas)
        return replace(
            base_platform,
            settings=settings,
            store=MemoryStore(),
            coord=coord,
            publisher=bus,
            policy=PolicyEngine(settings, coord),
            model=model or StandInModel(),
            knowledge=type(base_platform.knowledge).from_files(
                settings.runbooks_dir, settings.history_file
            ),
        )

    return _make


@pytest.fixture
def platform(make_platform) -> Platform:
    return make_platform()


@pytest.fixture
def service(platform) -> IncidentService:
    return IncidentService(platform)


def run_to_end(
    service: IncidentService, scenario_id: str, decision: str = "approve", **kw: Any
) -> IncidentState:
    scenario = service.p.scenarios.get(scenario_id)
    if scenario is None:
        from incident_agents.sim.scenarios import find_scenario

        scenario = find_scenario(service.p.scenarios, scenario_id)
    result = service.handle_alert(service.alert_for(scenario), **kw)
    state = service.state_of(result["incident_id"])
    assert state is not None
    for _ in range(5):
        if state.status != "awaiting_approval" or decision == "none":
            break
        service.decide_approval(state.incident_id, decision, "test-approver", "test decision")
        state = service.state_of(result["incident_id"])
        assert state is not None
    return state


class ScriptedModel(StandInModel):
    """The stand-in, except that some replies are scripted per role (in order)."""

    name = "scripted"

    def __init__(self, script: dict[str, list[Any]]) -> None:
        super().__init__()
        self.script = {role: list(replies) for role, replies in script.items()}
        self.seen: list[tuple[str, list[Message]]] = []

    def complete(self, messages: list[Message], tools: list[ToolSpec] | None = None) -> ModelReply:
        convo = Conversation(messages)
        self.seen.append((convo.role, list(messages)))
        queue = self.script.get(convo.role)
        if queue:
            item = queue.pop(0)
            if callable(item):
                item = item(convo)
            if isinstance(item, ModelReply):
                return item
            if isinstance(item, dict):
                return ModelReply(json.dumps(item), [], Usage(), self.name)
            return ModelReply(str(item), [], Usage(), self.name)
        return super().complete(messages, tools)


def tool_reply(*calls: tuple[str, dict[str, Any]]) -> ModelReply:
    return ModelReply(
        "",
        [ToolCall(f"t{uuid.uuid4().hex[:6]}", n, a) for n, a in calls],
        Usage(),
        "scripted",
    )


# integration helpers ---------------------------------------------------------------------------


def new_schema() -> str:
    return f"agentops_test_{uuid.uuid4().hex[:10]}"


def drop_schema(schema: str) -> None:
    import psycopg
    from psycopg import sql

    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def pg_schema():
    """A schema of its own for one test, migrated, dropped afterwards (the database is shared)."""
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not set")
    from incident_agents.store.migrate import migrate

    schema = new_schema()
    migrate(DATABASE_URL, schema)
    try:
        yield schema
    finally:
        drop_schema(schema)


@pytest.fixture
def pg_store(pg_schema):
    from incident_agents.store.postgres import PgStore

    store = PgStore(DATABASE_URL, pg_schema, pool_max=4)
    try:
        yield store
    finally:
        store.close()


@pytest.fixture
def redis_coord():
    if not REDIS_URL:
        pytest.skip("REDIS_URL is not set")
    from incident_agents.coord.coordination import RedisCoordinator

    coord = RedisCoordinator.from_url(REDIS_URL, f"agent:test:{uuid.uuid4().hex[:8]}:")
    try:
        yield coord
    finally:
        coord.delete_prefix()


@pytest.fixture
def schemas() -> Schemas:
    return Schemas(make_settings().schemas_dir)
