# Author: Animesh Kumar Dubey

"""Integration tests against PostgreSQL with pgvector (DATABASE_URL), one schema per test."""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import replace
from pathlib import Path

import psycopg
import pytest

from incident_agents.coord.coordination import LockBusy
from incident_agents.engine.graph import SimulatedCrash
from incident_agents.policy.audit import verify_chain
from incident_agents.rag.corpus import load_history, load_runbooks
from incident_agents.rag.knowledge import make_embedder
from incident_agents.service import IncidentService, Platform
from incident_agents.store.base import ConflictError, StaleFenceError
from incident_agents.store.migrate import MIGRATIONS_DIR, MigrationError, migrate

from .conftest import DATABASE_URL, REDIS_URL, make_settings, run_to_end

pytestmark = pytest.mark.postgres
ROOT = Path(__file__).resolve().parent.parent


def pg_platform(make_platform, store, **settings):
    base = make_platform(**settings)
    from incident_agents.store.postgres import PgKnowledge

    kn = PgKnowledge(store, make_embedder(base.settings))
    kn.index_runbooks(load_runbooks(base.settings.runbooks_dir))
    kn.index_history(load_history(base.settings.history_file))
    return replace(base, store=store, knowledge=kn)


def _incident(store, incident_id="inc-1", run_id="run-1"):
    store.create_incident(
        {
            "id": incident_id,
            "fingerprint": "f",
            "scenario": "s",
            "service": "x",
            "signal": "y",
            "title": "t",
            "status": "running",
        },
        {"alert_id": f"alt-{incident_id}", "service": "x"},
    )
    store.create_run(
        {
            "id": run_id,
            "incident_id": incident_id,
            "status": "running",
            "model": "standin",
            "next_node": "triage",
        }
    )


def _state(incident_id="inc-1", status="running"):
    return {
        "incident_id": incident_id,
        "status": status,
        "sim": {"clock": 61},
        "budget": {"tool_calls": 1, "tokens_in": 5, "tokens_out": 5},
        "timeline": [],
        "hypothesis": None,
        "proposal": None,
        "policy": None,
    }


def test_migrations_are_idempotent_and_refuse_edited_files(pg_schema, tmp_path):
    assert migrate(DATABASE_URL, pg_schema) == []  # already applied by the fixture
    with psycopg.connect(DATABASE_URL) as conn:
        tables = {
            r[0]
            for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = %s",
                (pg_schema,),
            )
        }
    assert {
        "incidents",
        "runs",
        "checkpoints",
        "steps",
        "tool_calls",
        "approvals",
        "audit_log",
        "runbook_chunks",
        "incident_memory",
        "actions",
    } <= tables
    edited = tmp_path / "migrations"
    shutil.copytree(MIGRATIONS_DIR, edited)
    first = sorted(edited.glob("001_*.sql"))[0]
    first.write_text(first.read_text() + "\n-- edited\n")
    with pytest.raises(MigrationError, match="changed after it was applied"):
        migrate(DATABASE_URL, pg_schema, edited)


def test_checkpoints_steps_and_fencing(pg_store):
    _incident(pg_store)
    pg_store.save_checkpoint(
        "run-1",
        1,
        "triage",
        _state(),
        "investigate",
        3,
        {
            "node": "triage",
            "duration_ms": 1.0,
            "status": "running",
            "next_node": "investigate",
            "interrupted": None,
        },
    )
    latest = pg_store.latest_checkpoint("run-1")
    assert latest.seq == 1 and latest.next_node == "investigate"
    assert pg_store.steps("run-1")[0]["node"] == "triage"
    assert pg_store.get_run("run-1")["fence"] == 3
    with pytest.raises(StaleFenceError):
        pg_store.save_checkpoint(
            "run-1",
            2,
            "investigate",
            _state(),
            "verify",
            2,
            {
                "node": "investigate",
                "duration_ms": 1.0,
                "status": "running",
                "next_node": "x",
                "interrupted": None,
            },
        )
    assert pg_store.latest_checkpoint("run-1").seq == 1  # the stale write left no trace


def test_audit_log_is_chained_and_append_only(pg_store):
    for i in range(4):
        pg_store.append_audit(
            {
                "incident_id": "inc-1",
                "run_id": "run-1",
                "actor": "test",
                "kind": "tool_call",
                "name": f"t{i}",
                "args": {"token": "x"},
                "outcome": "ok",
            }
        )
    entries = pg_store.audit_entries()
    assert [e["seq"] for e in entries] == [1, 2, 3, 4]
    assert verify_chain(entries)[0]
    assert entries[0]["args"]["token"] == "[REDACTED]"
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(f'SET search_path TO "{pg_store.schema}", public')
        with pytest.raises(psycopg.Error):
            conn.execute("UPDATE audit_log SET outcome = 'denied' WHERE seq = 2")
        with pytest.raises(psycopg.Error):
            conn.execute("DELETE FROM audit_log WHERE seq = 4")
    assert verify_chain(pg_store.audit_entries())[0]


def test_concurrent_audit_appends_stay_gapless(pg_store):
    def write(n):
        for i in range(10):
            pg_store.append_audit(
                {
                    "incident_id": "i",
                    "run_id": "r",
                    "actor": f"w{n}",
                    "kind": "tool_call",
                    "name": str(i),
                    "args": {},
                    "outcome": "ok",
                }
            )

    threads = [threading.Thread(target=write, args=(n,)) for n in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    entries = pg_store.audit_entries()
    assert len(entries) == 40 and verify_chain(entries)[0]


def test_approvals_and_action_ledger(pg_store):
    _incident(pg_store)
    approval = {
        "id": "apr-1",
        "incident_id": "inc-1",
        "run_id": "run-1",
        "action": {"action": "rollback_deploy", "target": "checkout"},
        "risk": "high",
        "reasons": ["tier 1"],
    }
    pg_store.create_approval(approval)
    with pytest.raises(ConflictError):
        pg_store.create_approval({**approval, "id": "apr-2"})
    assert pg_store.pending_approval("inc-1")["id"] == "apr-1"
    decided = pg_store.decide_approval("apr-1", "approved", "alice", "ok")
    assert decided["status"] == "approved"
    with pytest.raises(ConflictError):
        pg_store.decide_approval("apr-1", "rejected", "bob", "too late")
    record = {
        "incident_id": "inc-1",
        "run_id": "run-1",
        "action": {"action": "restart_pods", "target": "search", "params": {"percent": 50}},
        "outcome": "executed",
        "message": "done",
        "sim_minute": 70,
    }
    assert pg_store.record_action("run-1:action:1", record) is True
    assert pg_store.record_action("run-1:action:1", record) is False
    stored = pg_store.action_record("run-1:action:1")
    assert stored["outcome"] == "executed" and stored["action"]["params"] == {"percent": 50}


def test_pgvector_hybrid_search_and_episodic_memory(pg_store):
    from incident_agents.store.postgres import PgKnowledge

    settings = make_settings()
    kn = PgKnowledge(pg_store, make_embedder(settings))
    assert kn.index_runbooks(load_runbooks(settings.runbooks_dir)) >= 40
    kn.index_history(load_history(settings.history_file))
    hits = kn.search_runbooks("timed out acquiring connection from pool", k=3)
    assert "db_pool_exhaustion" in {h["fault_type"] for h in hits}
    assert set(hits[0]["ranks"]) <= {"keyword", "vector"}
    kn.remember(
        {
            "id": "inc-zebra",
            "title": "zebra stripes fading",
            "service": "search",
            "fault_type": "memory_leak",
            "symptoms": "zebra stripes fading",
            "root_cause": "leak",
            "resolution": "restart_pods search",
        }
    )
    assert kn.find_similar_incidents("zebra stripes", k=1)[0]["incident_id"] == "inc-zebra"


def test_full_run_with_postgres_as_the_checkpointer(make_platform, pg_store):
    service = IncidentService(pg_platform(make_platform, pg_store))
    state = run_to_end(service, "s11")
    assert state.status == "mitigated"
    run = pg_store.runs_for(state.incident_id)[0]
    assert run["status"] == "mitigated" and run["finished_at"] is not None
    assert len(pg_store.checkpoints(run["id"])) == state.budget.steps
    assert pg_store.get_incident(state.incident_id)["hypothesis"]["fault_type"] == "upstream_outage"
    assert len(pg_store.tool_calls(run["id"])) == state.budget.tool_calls
    assert verify_chain(pg_store.audit_entries())[0]


def test_crashed_runs_are_recovered(make_platform, pg_store):
    service = IncidentService(pg_platform(make_platform, pg_store))
    scenario = service.p.scenarios["s05-memory-leak-recommendations"]
    with pytest.raises(SimulatedCrash):
        service.handle_alert(service.alert_for(scenario), crash_after_step=2)
    assert len(pg_store.stale_runs(0)) == 1
    recovered = service.recover_stale_runs(0)
    assert len(recovered) == 1 and recovered[0].endswith(":mitigated")
    assert pg_store.stale_runs(0) == []


def _cli_env(schema: str, prefix: str) -> dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        not in {
            "KAFKA_BOOTSTRAP_SERVERS",
            "OPENAI_API_KEY",
            "ANTHROPIC_API_KEY",
            "LLM_PROVIDER",
            "AGENTOPS_STATE_FILE",
        }
    }
    env.update(
        DATABASE_URL=DATABASE_URL,
        DB_SCHEMA=schema,
        REDIS_KEY_PREFIX=prefix,
        LOCK_TTL_MS="1500",
        PYTHONPATH=str(ROOT),
    )
    return env


@pytest.fixture
def cli_prefix():
    """A Redis key prefix for the CLI subprocesses, removed afterwards (when Redis is in use)."""
    prefix = f"agent:test:{uuid.uuid4().hex[:8]}:"
    yield prefix
    if REDIS_URL:
        from incident_agents.coord.coordination import RedisCoordinator

        RedisCoordinator.from_url(REDIS_URL, prefix).delete_prefix()


def test_kill_9_mid_run_then_resume_from_the_postgres_checkpoint(pg_schema, pg_store, cli_prefix):
    """A real process is killed with SIGKILL between nodes; a new process resumes the run."""
    env = _cli_env(pg_schema, cli_prefix)
    proc = subprocess.Popen(
        [sys.executable, "-m", "incident_agents", "simulate", "s05", "--step-delay", "0.5"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    run_id = None
    deadline = time.time() + 60
    while time.time() < deadline:
        with psycopg.connect(DATABASE_URL) as conn:
            row = conn.execute(f'SELECT id, last_seq FROM "{pg_schema}".runs').fetchone()
        if row and row[1] >= 3:
            run_id = row[0]
            break
        time.sleep(0.1)
    proc.send_signal(signal.SIGKILL)
    proc.wait(10)
    assert run_id is not None, proc.stdout.read().decode()
    run = pg_store.get_run(run_id)
    assert run["status"] == "running" and 3 <= run["last_seq"] < 8
    killed_at = run["last_seq"]
    time.sleep(1.7)  # if Redis holds the lock, let its TTL run out (the owner is dead)
    out = subprocess.run(
        [sys.executable, "-m", "incident_agents", "resume", run_id],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert out.returncode == 0, out.stdout + out.stderr
    assert "status: mitigated" in out.stdout
    run = pg_store.get_run(run_id)
    assert run["status"] == "mitigated" and run["last_seq"] > killed_at
    steps = [s["seq"] for s in pg_store.steps(run_id)]
    assert steps == list(range(1, len(steps) + 1))  # no gap, no duplicate across the crash
    with psycopg.connect(DATABASE_URL) as conn:
        executed = conn.execute(f'SELECT count(*) FROM "{pg_schema}".actions').fetchone()[0]
    assert executed == 1


@pytest.mark.redis
def test_two_workers_contend_for_one_incident(make_platform, pg_store, redis_coord):
    """Worker A runs the incident; worker B is refused the lock. When A stalls past its lock TTL,
    B takes over with a higher fencing token and A's late checkpoint write is rejected."""
    platform = pg_platform(make_platform, pg_store, lock_ttl_ms=5000)
    a = IncidentService(replace(platform, coord=redis_coord), owner="worker-a")
    b = IncidentService(replace(platform, coord=redis_coord), owner="worker-b")
    scenario = platform.scenarios["s05-memory-leak-recommendations"]
    opened = a.handle_alert(a.alert_for(scenario), run=False)
    state = opened["state"]
    result: dict = {}
    thread = threading.Thread(
        target=lambda: result.update(final=a.run_state(state, step_delay_s=0.3))
    )
    thread.start()
    time.sleep(0.5)
    with pytest.raises(LockBusy):
        b.resume(state.run_id)
    thread.join(60)
    assert result["final"].status == "mitigated"
    # the stale-writer case, step by step
    incident, run = state.incident_id, state.run_id
    fence_a = redis_coord.acquire(incident, "worker-a", 200)
    assert redis_coord.acquire(incident, "worker-b", 5000) is None
    time.sleep(0.3)  # worker A stalls (GC pause) and its lock expires
    fence_b = redis_coord.acquire(incident, "worker-b", 5000)
    assert fence_b > fence_a
    last = pg_store.latest_checkpoint(run)
    step = {
        "node": "communicate",
        "duration_ms": 1.0,
        "status": "mitigated",
        "next_node": None,
        "interrupted": None,
    }
    pg_store.save_checkpoint(run, last.seq + 1, "communicate", last.state, None, fence_b, step)
    with pytest.raises(StaleFenceError):
        pg_store.save_checkpoint(run, last.seq + 2, "communicate", last.state, None, fence_a, step)


def test_platform_from_settings_indexes_an_empty_schema(pg_schema):
    settings = make_settings(database_url=DATABASE_URL, db_schema=pg_schema)
    platform = Platform.from_settings(settings)
    try:
        assert platform.store.backend == "postgres"
        assert platform.knowledge.counts()["runbook_chunks"] >= 40
        assert platform.store.ping()
    finally:
        platform.close()
