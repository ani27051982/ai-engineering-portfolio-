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

from incident_agents.coord.coordination import LockBusy, MemoryCoordinator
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
        "sim_minute": 70,
    }
    key = "run-1:action:1"
    assert pg_store.begin_action(key, record, 1) is True
    assert pg_store.begin_action(key, record, 1) is False  # claimed once
    with pytest.raises(StaleFenceError):
        pg_store.begin_action("run-1:action:2", record, 0)
    assert pg_store.unannounced_actions(-1) == []  # it has no outcome to announce yet
    entry = {"actor": "executor", "kind": "action", "name": "restart_pods", "outcome": "executed"}
    assert pg_store.finish_action(key, "executed", "done", 71, entry) is True
    assert pg_store.finish_action(key, "failed", "late", 72, entry) is False
    stored = pg_store.action_record(key)
    assert stored["outcome"] == "executed" and stored["action"]["params"] == {"percent": 50}
    assert [e["outcome"] for e in pg_store.audit_entries()] == ["executed"]
    assert [a["idempotency_key"] for a in pg_store.unannounced_actions(-1)] == [key]
    assert [a["id"] for a in pg_store.unannounced_approvals(-1)] == ["apr-1"]
    pg_store.mark_action_announced(key)
    pg_store.mark_approval_announced("apr-1")
    assert pg_store.unannounced_actions(-1) == [] == pg_store.unannounced_approvals(-1)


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


def _index_rows(schema):
    with psycopg.connect(DATABASE_URL) as conn:
        chunks = conn.execute(f'SELECT count(*) FROM "{schema}".runbook_chunks').fetchone()[0]
        memory = conn.execute(f'SELECT count(*) FROM "{schema}".incident_memory').fetchone()[0]
    return chunks, memory


def test_processes_that_start_together_index_once(pg_schema):
    settings = make_settings(database_url=DATABASE_URL, db_schema=pg_schema)
    errors = []

    def start():
        try:
            Platform.from_settings(settings).close()
        except Exception as exc:  # noqa: BLE001 - reported by the assertion
            errors.append(repr(exc))

    threads = [threading.Thread(target=start) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert _index_rows(pg_schema) == (69, 16)


def test_the_index_follows_the_files_and_the_embedder(pg_schema, pg_store, tmp_path):
    from incident_agents.rag.retrieval import HashingEmbedder
    from incident_agents.store.postgres import PgKnowledge

    settings = make_settings()
    runbooks, history = load_runbooks(settings.runbooks_dir), load_history(settings.history_file)
    kn = PgKnowledge(pg_store, make_embedder(settings))
    kn.index_runbooks(runbooks)  # and the process stops before the history is indexed
    kn.ensure_indexed(runbooks, history)
    assert _index_rows(pg_schema) == (69, 16)
    kn.remember(
        {
            "id": "inc-1",
            "title": "zebra stripes fading",
            "symptoms": "zebra",
            "root_cause": "leak",
            "resolution": "restart",
        }
    )
    runbooks[0].text = "xylophone maintenance"
    history[0].title, history[0].meta["resolution"] = "a new title", "a new resolution"
    other = HashingEmbedder(384)
    other.name = "another-embedder"
    changed = PgKnowledge(pg_store, other)
    changed.ensure_indexed(runbooks, history)
    assert changed.search_runbooks("xylophone", k=1)[0]["text"] == "xylophone maintenance"
    with psycopg.connect(DATABASE_URL) as conn:
        rows = conn.execute(
            f'SELECT DISTINCT embedder FROM "{pg_schema}".incident_memory UNION '
            f'SELECT DISTINCT embedder FROM "{pg_schema}".runbook_chunks'
        ).fetchall()
        row = conn.execute(
            f'SELECT title, resolution FROM "{pg_schema}".incident_memory WHERE incident_id = %s',
            (history[0].id,),
        ).fetchone()
    assert rows == [("another-embedder",)]  # the remembered incident was embedded again too
    assert row == ("a new title", "a new resolution")


def test_a_store_that_is_there_starts_without_the_embeddings_provider(pg_store):
    from incident_agents.llm.base import LLMError
    from incident_agents.store.postgres import PgKnowledge

    class Down:
        name, dim = "openai:x", 384

        def embed(self, texts):
            raise LLMError("OpenAI embeddings returned HTTP 500")

    settings = make_settings()
    runbooks, history = load_runbooks(settings.runbooks_dir), load_history(settings.history_file)
    with pytest.raises(LLMError):
        PgKnowledge(pg_store, Down()).ensure_indexed(runbooks, history)
    PgKnowledge(pg_store, make_embedder(settings)).ensure_indexed(runbooks, history)
    PgKnowledge(pg_store, Down()).ensure_indexed(runbooks, history)  # keeps what is there


def test_rows_of_the_previous_version_are_not_announced_again(pg_store):
    """During a rolling update the old version still writes, without the new columns."""
    _incident(pg_store)
    with pg_store.pool.connection() as conn:
        conn.execute(
            "INSERT INTO actions (idempotency_key, incident_id, run_id, action, outcome, message,"
            " sim_minute) VALUES ('k', 'inc-1', 'run-1', '{}', 'executed', 'done', 70)"
        )
        conn.execute(
            "INSERT INTO approvals (id, incident_id, run_id, action, risk) "
            "VALUES ('apr-old', 'inc-1', 'run-1', '{}', 'high')"
        )
    assert pg_store.unannounced_actions(-1) == [] == pg_store.unannounced_approvals(-1)


def test_the_same_alert_handled_twice_at_once_opens_one_incident(make_platform, pg_store):
    platform = pg_platform(make_platform, pg_store)
    services = [
        IncidentService(replace(platform, coord=MemoryCoordinator())) for _ in range(6)
    ]  # no shared dedup window, so only the database can tell
    alert = services[0].alert_for(platform.scenarios["s05-memory-leak-recommendations"])
    barrier, outcomes = threading.Barrier(6), []

    def handle(service):
        barrier.wait()
        outcomes.append(service.handle_alert(alert, run=False)["outcome"])

    threads = [threading.Thread(target=handle, args=(s,)) for s in services]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(outcomes) == ["already_received"] * 5 + ["opened"]
    assert len(pg_store.list_incidents()) == 1


def test_every_wait_for_the_database_has_an_end(pg_store):
    with pg_store.pool.connection() as conn:
        limits = [
            conn.execute(f"SHOW {name}").fetchone()[name]
            for name in ("statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout")
        ]
        assert limits == ["30s", "10s", "30s"]
        params = conn.info.get_parameters()
        assert params["connect_timeout"] == "5" and params["tcp_user_timeout"] == "15000"
    # connections that the server closed (restart, failover) are not handed out
    with pg_store.pool.connection() as conn:
        pid = conn.info.backend_pid
    with psycopg.connect(DATABASE_URL, autocommit=True) as admin:
        admin.execute("SELECT pg_terminate_backend(%s)", (pid,))
    time.sleep(0.1)
    assert pg_store.list_incidents() == []


def test_the_audit_log_is_read_in_pages(pg_store, monkeypatch):
    from incident_agents.policy.audit import ChainVerifier

    entry = {"actor": "t", "kind": "tool_call", "name": "n", "outcome": "ok"}
    for _ in range(7):
        pg_store.append_audit(entry)
    monkeypatch.setattr(ChainVerifier, "PAGE", 3)
    verifier = ChainVerifier()
    assert verifier.verify(pg_store) == (True, verifier.verify(pg_store)[1])
    pg_store.append_audit(entry)
    ok, message = verifier.verify(pg_store)
    assert ok and message.startswith("8 entries verified")
    assert [e["seq"] for e in pg_store.audit_entries(after_seq=5, limit=2)] == [6, 7]


def test_only_the_api_and_the_worker_rewrite_the_index(pg_schema, monkeypatch, tmp_path, capsys):
    from incident_agents import cli
    from incident_agents.api import create_app

    settings = make_settings(database_url=DATABASE_URL, db_schema=pg_schema)
    Platform.from_settings(settings, update_index=True).close()
    shutil.copytree(settings.runbooks_dir, tmp_path / "runbooks")  # another checkout
    sorted((tmp_path / "runbooks").glob("*.md"))[0].unlink()
    other = settings.with_(runbooks_dir=tmp_path / "runbooks")
    monkeypatch.setattr(cli.Settings, "from_env", classmethod(lambda cls: other))
    assert cli.main(["verify-audit"]) == 0 and "OK" in capsys.readouterr().out
    assert _index_rows(pg_schema) == (69, 16)
    app = create_app(settings=other)
    app.state.platform.close()
    assert _index_rows(pg_schema)[0] < 69
