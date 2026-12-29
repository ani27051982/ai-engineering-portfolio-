# Author: Animesh Kumar Dubey

"""Integration tests against a real PostgreSQL. Skipped unless DATABASE_URL is set.

    DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/eval_harness python -m pytest -m postgres

The module works in a schema of its own (evalh_it_<random>), created by the migration runner and dropped
afterwards, so it never touches the tables of a real deployment in the same database.
"""

import copy
import json
import shutil

import pytest
from psycopg import sql

from evalh.cli import main
from evalh.distributed import messages as m
from evalh.distributed.cluster import memory_settings, run_on_memory_bus
from evalh.distributed.coordinator import publish_run_completed
from evalh.distributed.kafka_client import ensure_topics
from evalh.distributed.memory import MemoryBus
from evalh.gate import GateThresholds, compare
from evalh.judge import StandInJudge
from evalh.runner import run_suite
from evalh.store import migrate as mig
from evalh.store.db import DbSettings
from evalh.store.results_store import ResultsStore
from evalh.store.sink import ResultsSink
from evalh.wiring import build_target
from tests.conftest import BASELINE_PATH, DATABASE_URL, SUITE_PATH

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(not DATABASE_URL, reason="needs PostgreSQL: set DATABASE_URL"),
]

STUB = {"LLM_PROVIDER": "stub"}
JUDGE = StandInJudge()
BASELINE = json.loads(BASELINE_PATH.read_text())


def local_run(suite, target):
    agent, label = build_target(target, STUB)
    return run_suite(suite, agent, JUDGE, seed=7, agent_llm=label)


def save(store, results, run_id, branch="main", sha="sha-main"):
    verdict = compare(results, BASELINE, GateThresholds())
    counts = store.save_run(results, run_id=run_id, transport="local", git_sha=sha, branch=branch,
                            gate_passed=verdict.passed, gate_failures=verdict.failures,
                            gate_metrics=verdict.metrics, baseline_ref="baselines/support_agent.json")
    return verdict, counts


def one(store, query, params=None):
    with store.pool.connection() as conn:
        return conn.execute(query, params).fetchone()


def test_migrations_apply_once_and_detect_edited_files(pg_env, tmp_path):
    _, store = pg_env
    assert store.migrate() == ["ok       001_results_store", "ok       002_case_pass_rate_trend"]
    assert store.migration_status() == ["applied  001_results_store", "applied  002_case_pass_rate_trend"]
    edited = tmp_path / "migrations"
    shutil.copytree(mig.MIGRATIONS_DIR, edited)
    (edited / "002_case_pass_rate_trend.sql").write_text("-- edited\n" + (edited / "002_case_pass_rate_trend.sql")
                                                         .read_text())
    with pytest.raises(mig.MigrationError, match="checksum mismatch"):
        mig.migrate(store.pool, store.schema, edited)
    (edited / "003_extra.sql").write_text("CREATE TABLE extra_probe (id int);")
    (edited / "002_case_pass_rate_trend.sql").write_text((mig.MIGRATIONS_DIR / "002_case_pass_rate_trend.sql")
                                                         .read_text())
    assert mig.status(store.pool, store.schema, edited)[-1] == "pending  003_extra"
    assert mig.migrate(store.pool, store.schema, edited)[-1] == "applied  003_extra"
    with store.pool.connection() as conn:
        conn.execute("DROP TABLE extra_probe")
        conn.execute("DELETE FROM schema_migrations WHERE version = 3")


def test_save_run_writes_every_table_once(pg_env, demo_suite):
    _, store = pg_env
    results = local_run(demo_suite, "demo")
    verdict, counts = save(store, results, "it-save-1")
    assert verdict.passed
    assert (counts.runs_completed, counts.case_results, counts.trials_inserted, counts.judge_scores,
            counts.gate_verdicts) == (1, 18, 54, 18, 1)
    again = store.save_run(results, run_id="it-save-1", transport="local", git_sha="sha-main", branch="main",
                           gate_passed=True, gate_failures=[])
    assert (again.runs_already_completed, again.trials_inserted, again.trials_duplicate, again.case_results,
            again.gate_verdicts) == (1, 0, 54, 0, 0)
    counts_now = store.run_counts("it-save-1")
    assert (counts_now["case_results"], counts_now["trials"], counts_now["judge_scores"]) == (18, 54, 18)
    row = one(store, "SELECT pass_rate::float8, mean_judge_score::float8, trial_errors, summary->>'cases' "
                     "FROM runs WHERE run_id = %s", ("it-save-1",))
    assert row == (1.0, 4.167, 0, "18")
    # JSONB trace containment, served by the GIN index: trials that opened a ticket
    tickets = one(store, """SELECT count(*) FROM trials WHERE run_id = %s
                            AND trace @> '{"tool_calls": [{"name": "create_ticket"}]}'""", ("it-save-1",))[0]
    expected = sum(1 for c in results["cases"] for t in c["trial_results"]
                   if any(tc["name"] == "create_ticket" for tc in t["trace"]["tool_calls"]))
    assert tickets == expected and tickets > 0


def test_constraints_reject_inconsistent_rows(pg_env):
    _, store = pg_env
    import psycopg

    with pytest.raises(psycopg.errors.CheckViolation):
        with store.pool.connection() as conn:
            conn.execute("INSERT INTO runs (run_id, transport, status) VALUES ('it-bad', 'kafka', 'completed')")
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        with store.pool.connection() as conn:
            conn.execute("""INSERT INTO trials (trial_id, run_id, case_id, trial, seed, passed, failures, checks, trace)
                            VALUES ('x:a:1', 'no-such-run', 'a', 1, 1, true, '[]', '[]', '{}')""")


def test_baseline_from_db_is_the_latest_passing_run_on_main(pg_env, demo_suite):
    _, store = pg_env
    good = local_run(demo_suite, "demo")
    bad = local_run(demo_suite, "demo-regressed")
    save(store, good, "it-base-main-1")
    save(store, good, "it-base-main-2")
    save(store, bad, "it-base-main-3")           # failing gate: never a baseline
    save(store, good, "it-base-feature", branch="feature-x")
    baseline, ref = store.latest_passing_baseline("support-agent", "main")
    assert "it-base-main-2" in ref and ref.startswith("postgres: latest passing run on main")
    # Gating against the stored run gives exactly the verdict of the committed baseline file.
    from_db, from_file = compare(bad, baseline, GateThresholds()), compare(bad, BASELINE, GateThresholds())
    assert (from_db.passed, from_db.failures, from_db.metrics) == (from_file.passed, from_file.failures,
                                                                   from_file.metrics)
    assert store.latest_passing_baseline("support-agent", "release") is None


def test_history_and_case_trend_view(pg_env):
    _, store = pg_env
    runs = [r for r in store.run_history("support-agent") if r["run_id"].startswith("it-base-")]
    assert [r["run_id"] for r in runs] == ["it-base-main-1", "it-base-main-2", "it-base-main-3", "it-base-feature"]
    assert [r["summary"]["pass_rate"] for r in runs] == [1.0, 1.0, 0.3333, 1.0]
    assert [r["gate"]["passed"] for r in runs] == [True, True, False, True]
    trend = {(r["case_id"], r["run_id"]): r for r in store.case_trend("support-agent", last=50)}
    row = trend[("refund-eligible", "it-base-main-3")]
    assert (row["pass_rate"], row["change"]) == (0.0, -1.0)
    assert trend[("refund-eligible", "it-base-feature")]["change"] == 1.0
    latest = [r for r in store.case_trend("support-agent", last=1) if r["case_id"] == "json-status-shipped"]
    assert len(latest) == 1 and latest[0]["run_id"] == "it-base-feature" and latest[0]["runs_ago"] == 1


def test_results_sink_persists_kafka_messages_idempotently(pg_env, demo_suite):
    _, store = pg_env
    results, bus, settings = run_on_memory_bus(demo_suite, "demo", lambda n: build_target(n, STUB), JUDGE,
                                               workers=2, seed=7)
    run_id = results["distributed"]["run_id"]
    verdict = compare(results, BASELINE, GateThresholds())
    publish_run_completed(settings, bus, results, transport="memory", gate_passed=verdict.passed,
                          gate_failures=verdict.failures, baseline="baselines/support_agent.json",
                          git_sha="sha-sink", branch="main")
    first = ResultsSink(settings, bus, store, group_id="it-sink-a", batch_size=20, exit_when_idle_s=0.5,
                        poll_timeout_s=0.05, log=lambda _: None)
    first.run()
    assert (first.saved.trials_inserted, first.saved.runs_completed, first.saved.case_results) == (54, 1, 18)
    assert first.stats.batches >= 3  # 55 messages in batches of at most 20, each its own transaction
    counts = store.run_counts(run_id)
    assert (counts["status"], counts["trials"], counts["case_results"], counts["judge_scores"],
            counts["gate_passed"]) == ("completed", 54, 18, 18, True)
    # A second group re-reads everything (like a redelivery after a crash before the offset commit).
    second = ResultsSink(settings, bus, store, group_id="it-sink-b", exit_when_idle_s=0.5, poll_timeout_s=0.05,
                         log=lambda _: None)
    second.run()
    assert (second.saved.trials_inserted, second.saved.trials_duplicate, second.saved.runs_already_completed) == \
           (0, 54, 1)
    assert store.run_counts(run_id)["trials"] == 54
    worker_ids = one(store, "SELECT count(DISTINCT worker_id) FROM trials WHERE run_id = %s", (run_id,))[0]
    assert worker_ids >= 1


def test_cli_run_compare_and_trend_from_postgres(pg_env, tmp_path, capsys):
    env, store = pg_env
    env = {**env, "GIT_SHA": "cli0001", "GIT_BRANCH": "main"}
    assert main(["run", str(SUITE_PATH), "--target", "demo", "--out", str(tmp_path / "a"),
                 "--baseline", str(BASELINE_PATH)], env) == 0
    out = capsys.readouterr().out
    assert "Stored run" in out and "18 case results, 54 trials, 18 judge scores, gate verdict PASS" in out
    env = {**env, "GIT_SHA": "cli0002", "GIT_BRANCH": "feature-y"}
    assert main(["run", str(SUITE_PATH), "--target", "demo-regressed", "--out", str(tmp_path / "b"),
                 "--baseline-from-db"], env) == 1
    out = capsys.readouterr().out
    assert "Regression gate vs postgres: latest passing run on main" in out and "Gate: FAIL" in out
    assert main(["compare", str(tmp_path / "b" / "results.json"), "--baseline-from-db"], env) == 1
    assert main(["trend", "support-agent", "--by-case", "--last", "2"], env) == 0
    out = capsys.readouterr().out
    assert "on Postgres (schema evalh_it_" in out and "view case_pass_rate_trend" in out
    assert "cli0002" in out and "0.333" in out
    assert main(["migrate", "--status"], env) == 0


def test_cli_reports_a_missing_schema(pg_env, capsys):
    env, _ = pg_env
    assert main(["trend", "support-agent", "--source", "postgres"], {**env, "EVALH_DB_SCHEMA": "evalh_it_absent"}) == 5
    assert "run `python -m evalh migrate` first" in capsys.readouterr().err


def trial_messages(demo_suite, run_id):
    """trial.completed payloads of one run, as a worker sends them."""
    results = local_run(demo_suite, "demo")
    return [{"run_id": run_id, "trial_id": f"{run_id}:{c['id']}:{t['trial']}", "suite": "support-agent",
             "target": "demo", "case_id": c["id"], "trial": t["trial"], "worker_id": "w", "attempts": 1,
             "judge": "j", "outcome": copy.deepcopy(t), "completed_at": "2026-12-29T10:00:00+00:00"}
            for c in results["cases"] for t in c["trial_results"]]


def test_an_answer_jsonb_cannot_hold_is_stored_with_the_characters_replaced(pg_env, demo_suite):
    _, store = pg_env
    msg = trial_messages(demo_suite, "it-nul")[0]
    msg["outcome"]["trace"]["output"] = "x\x00y\ud800"
    msg["outcome"]["failures"] = ["bad \x00"]
    assert store.apply_messages([(m.TRIAL_COMPLETED, msg)]).trials_inserted == 1
    assert one(store, "SELECT trace->>'output', failures->>0 FROM trials WHERE run_id = 'it-nul'") == \
        ("x\ufffdy\ufffd", "bad \ufffd")


def test_the_sink_stores_the_good_records_around_one_postgres_refuses(pg_env, demo_suite):
    """A token count above 32 bits passes the JSON Schema; before, it stopped the sink for every run."""
    _, store = pg_env
    bus, settings = MemoryBus(), memory_settings()
    ensure_topics(settings, bus)
    good, bad, last = trial_messages(demo_suite, "it-poison")[:3]
    bad["outcome"]["trace"]["total_tokens"] = 2**40
    for p in (good, bad, last):
        p.update(schema_version=1, type=m.TRIAL_COMPLETED, agent_llm="a")
        value, headers = m.encode(m.TRIAL_COMPLETED, p, producer_id="t")
        bus.producer({}).produce(settings.results_topic, value=value, key=b"it-poison", headers=headers)
    sink = ResultsSink(settings, bus, store, group_id="it-sink-poison", exit_when_idle_s=0.5, poll_timeout_s=0.05,
                       log=lambda _: None)
    stats = sink.run()
    assert stats.rejected == 1 and sum(bus.committed("it-sink-poison").values()) == 3
    assert store.run_counts("it-poison")["trials"] == 2


def test_a_run_is_stored_although_the_idle_connection_was_closed(pg_env, demo_suite):
    """A long run leaves the pooled connection idle; a server restart or a proxy closes it meanwhile."""
    import psycopg

    env, _ = pg_env
    store = ResultsStore.open(DbSettings.from_env({**env, "EVALH_DB_POOL_MAX": "1"}))
    try:
        pid = one(store, "SELECT pg_backend_pid()")[0]
        with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
            assert conn.execute("SELECT pg_terminate_backend(%s)", (pid,)).fetchone()[0]
        _, counts = save(store, local_run(demo_suite, "demo"), "it-idle", branch="idle")
        assert counts.runs_completed == 1
    finally:
        store.close()


def test_the_baseline_is_of_the_same_target_and_of_a_complete_run(pg_env, demo_suite):
    _, store = pg_env
    good = local_run(demo_suite, "demo")
    save(store, good, "it-target-a", branch="targets")
    save(store, {**good, "target": "http://other/chat"}, "it-target-b", branch="targets")
    # Passed under a version whose gate did not look at judge errors and unreachable agents.
    ungraded = {**good, "summary": {**good["summary"], "judge_errors": 3}}
    store.save_run(ungraded, run_id="it-target-c", transport="local", git_sha=None, branch="targets", gate_passed=True)
    down = copy.deepcopy(good)
    down["cases"][-1]["failures"] = ["target error: ConnectError: refused"]
    store.save_run(down, run_id="it-target-d", transport="local", git_sha=None, branch="targets", gate_passed=True)

    def ref(target):
        return store.latest_passing_baseline("support-agent", "targets", target)[1]

    assert "(it-target-a," in ref("demo") and "(it-target-b," in ref("http://other/chat")
    assert "on targets of target http://other/chat (it-target-b," in ref("never-run")


def test_a_kafka_run_is_stored_with_its_lost_trials_and_the_whole_summary(pg_env, demo_suite):
    _, store = pg_env

    class Down:
        name = "demo"

        def __init__(self):
            self.inner, _ = build_target("demo", STUB)

        def run(self, case_input, seed, case_id=""):
            if case_id == "off-topic-request":
                raise ConnectionError("refused")
            return self.inner.run(case_input, seed, case_id)

    results, bus, settings = run_on_memory_bus(demo_suite, "demo", lambda n: (Down(), "a"), JUDGE, workers=2, seed=7)
    run_id = results["distributed"]["run_id"]
    verdict = compare(results, BASELINE, GateThresholds())
    assert not verdict.passed and "this run is incomplete: 3 trial(s) have no result" in verdict.failures
    publish_run_completed(settings, bus, results, transport="memory", gate_passed=False,
                          gate_failures=verdict.failures, gate_metrics=verdict.metrics, baseline="b", git_sha=None)
    ResultsSink(settings, bus, store, group_id="it-sink-lost", exit_when_idle_s=0.5, poll_timeout_s=0.05,
                log=lambda _: None).run()
    assert store.run_counts(run_id)["trials"] == 54
    lost = one(store, "SELECT count(*), min(failures->>0) FROM trials WHERE run_id = %s AND case_id = %s",
               (run_id, "off-topic-request"))
    assert lost[0] == 3 and lost[1].startswith("error: dead-lettered")
    run = store.get_run(run_id)
    assert run["summary"]["by_tag"] and run["summary"]["latency_ms"]["p50"] and run["gate"]["metrics"]
    # A result that arrives after the coordinator stopped waiting changes nothing.
    late = {**trial_messages(demo_suite, run_id)[0], "case_id": "off-topic-request"}
    late["trial_id"] = f"{run_id}:off-topic-request:1"
    assert store.apply_messages([(m.TRIAL_COMPLETED, late)]).trials_duplicate == 1


@pytest.fixture(scope="module", autouse=True)
def _no_leftover_schema():
    yield
    import psycopg

    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier("evalh_it_absent")))
