# Author: Animesh Kumar Dubey

"""Postgres, Redis and results-sink code paths that run without either service: settings, the judge cache
over a fake Redis client, report fields, migrations discovery, message fields for the sink, the sink's
commit-after-write rule over the in-memory bus, healthcheck, and CLI usage errors."""

import json
import threading
import time

import psycopg
import pytest

from evalh import health
from evalh.cli import main
from evalh.distributed import messages as m
from evalh.distributed.cluster import memory_settings, run_on_memory_bus
from evalh.distributed.coordinator import publish_run_completed
from evalh.distributed.memory import MemoryBus
from evalh.judge import JudgeResult, StandInJudge
from evalh.judge_cache import CachedJudge, cache_stats, clear_cache
from evalh.redis_support import RedisSettings
from evalh.report import aggregate, to_baseline
from evalh.run_lock import RunLock
from evalh.store.db import DbSettings
from evalh.store.migrate import MigrationError, discover
from evalh.store.results_store import SaveCounts
from evalh.store.sink import ResultsSink
from evalh.suite import JudgeSpec, parse_suite
from evalh.trace import storable
from evalh.wiring import build_judge, build_target
from tests.conftest import SUITE_PATH

STUB = {"LLM_PROVIDER": "stub"}
SPEC = JudgeSpec(rubric="Says it is `eligible`.", reference="It is eligible for a refund.")


class FakeRedis:
    """The handful of redis-py methods the judge cache uses, over a dict."""

    def __init__(self, fail: bool = False):
        self.data: dict[str, bytes] = {}
        self.ttl: dict[str, int] = {}
        self.hashes: dict[str, dict[str, int]] = {}
        self.fail, self.calls = fail, 0

    def _check(self):
        self.calls += 1
        if self.fail:
            raise ConnectionError("Error 111 connecting to localhost:6390. Connection refused.")

    def get(self, key):
        self._check()
        return self.data.get(key)

    def set(self, key, value, ex=None):
        self._check()
        self.data[key] = value.encode() if isinstance(value, str) else value
        self.ttl[key] = ex
        return True

    def hincrby(self, name, field, n):
        self._check()
        h = self.hashes.setdefault(name, {})
        h[field] = h.get(field, 0) + n

    def hgetall(self, name):
        return {k.encode(): str(v).encode() for k, v in self.hashes.get(name, {}).items()}

    def scan_iter(self, match, count=None):
        import fnmatch

        keys = list(self.data) + list(self.hashes)
        return [k.encode() for k in keys if fnmatch.fnmatch(k, match)]

    def unlink(self, *keys):
        n = 0
        for k in keys:
            k = k.decode()
            n += (self.data.pop(k, None) is not None) + (self.hashes.pop(k, None) is not None)
        return n


class CountingJudge(StandInJudge):
    def __init__(self):
        self.calls = 0

    def grade(self, spec, user_message, answer):
        self.calls += 1
        return super().grade(spec, user_message, answer)


def test_judge_cache_miss_then_hit_with_ttl_and_shared_counters():
    inner, client = CountingJudge(), FakeRedis()
    judge = CachedJudge(inner, client, prefix="t:", ttl_s=60)
    first = judge.grade(SPEC, "refund QM-1002", "It is eligible for a refund.")
    second = judge.grade(SPEC, "refund QM-1002", "It is eligible for a refund.")
    assert (first.cache, second.cache, inner.calls) == ("miss", "hit", 1)
    assert (second.score, second.reason) == (first.score, first.reason)
    key = judge.key(SPEC, "refund QM-1002", "It is eligible for a refund.")
    assert key.startswith("t:judge:v1:") and len(key) == len("t:judge:v1:") + 64 and client.ttl[key] == 60
    assert json.loads(client.data[key])["judge"] == inner.label
    assert judge.label == inner.label and dict(judge.counts) == {"miss": 1, "hit": 1}
    assert cache_stats(client, "t:") == {"entries": 1, "hits": 1, "misses": 1}
    assert clear_cache(client, "t:") == 2 and cache_stats(client, "t:")["entries"] == 0


def test_judge_cache_key_covers_judge_rubric_reference_input_and_output():
    judge = CachedJudge(StandInJudge(), FakeRedis(), prefix="t:")
    base = judge.key(SPEC, "msg", "answer")
    assert judge.key(SPEC, "msg", "answer") == base
    variants = [judge.key(SPEC, "msg 2", "answer"), judge.key(SPEC, "msg", "answer 2"),
                judge.key(JudgeSpec(rubric="other", reference=SPEC.reference), "msg", "answer"),
                judge.key(JudgeSpec(rubric=SPEC.rubric, reference="other"), "msg", "answer")]
    other = CachedJudge(CountingJudge(), FakeRedis(), prefix="t:")
    other.inner.label = "llm judge (openai:gpt-4o-mini)"
    variants.append(other.key(SPEC, "msg", "answer"))
    assert len({base, *variants}) == 6


def test_judge_errors_are_not_cached():
    class Failing(StandInJudge):
        def grade(self, spec, user_message, answer):
            return JudgeResult(None, "", "judge_error: malformed verdict twice (x)", 2)

    client = FakeRedis()
    judge = CachedJudge(Failing(), client, prefix="t:")
    assert judge.grade(SPEC, "m", "a").error and judge.grade(SPEC, "m", "a").cache == "miss"
    assert client.data == {}


def test_redis_down_grades_without_cache_and_backs_off():
    inner, client, logs = CountingJudge(), FakeRedis(fail=True), []
    judge = CachedJudge(inner, client, prefix="t:", log=logs.append)
    results = [judge.grade(SPEC, "m", f"a{i}") for i in range(5)]
    assert [r.cache for r in results] == ["unavailable"] * 5 and inner.calls == 5
    assert all(r.score is not None for r in results)
    assert client.calls == 1  # one failed GET, then the cache is skipped for 30 s
    assert len(logs) == 1 and "judge cache unavailable" in logs[0]


def test_judge_cache_counts_in_summary_but_not_in_baseline(demo_suite):
    judge = CachedJudge(StandInJudge(), FakeRedis(), prefix="t:")
    agent, label = build_target("demo", STUB)
    from evalh.runner import run_suite

    first = run_suite(demo_suite, agent, judge, seed=7, concurrency=1, agent_llm=label)
    second = run_suite(demo_suite, agent, judge, seed=7, concurrency=1, agent_llm=label)
    c1, c2 = first["summary"]["judge_cache"], second["summary"]["judge_cache"]
    assert c1["hits"] + c1["misses"] == 18 and c2 == {"hits": 18, "misses": 0, "unavailable": 0}
    assert "judge_cache" not in to_baseline(second)["summary"]
    assert to_baseline(second) == to_baseline(first)


def test_runs_without_a_cache_keep_their_exact_shape():
    suite = parse_suite({"suite": "s", "cases": [{"id": "a", "input": "hi", "judge": {"rubric": "`hi`"}}]})
    trial = {"trial": 1, "seed": 1, "passed": True, "failures": [], "checks": [],
             "judge": JudgeResult(5, "ok").to_dict(),
             "trace": {"latency_ms": 1.0, "total_tokens": 3, "tokens_estimated": True}}
    res = aggregate({"suite": "s"}, suite.cases, {"a": [trial]})
    assert "judge_cache" not in res["summary"] and "cache" not in trial["judge"]


def test_settings_from_env():
    assert DbSettings.from_env({}) is None and RedisSettings.from_env({}) is None
    db = DbSettings.from_env({"DATABASE_URL": "postgresql://u:secret@h:5432/eval_harness", "EVALH_DB_SCHEMA": "it_1"})
    assert db.schema == "it_1" and "secret" not in db.describe() and "u:***@h" in db.describe()
    with pytest.raises(ValueError, match="EVALH_DB_SCHEMA"):
        DbSettings.from_env({"DATABASE_URL": "postgresql://h/db", "EVALH_DB_SCHEMA": "x; drop table runs"})
    rs = RedisSettings.from_env({"REDIS_URL": "redis://localhost:6379/4", "EVALH_JUDGE_CACHE": "off"})
    assert rs.prefix == "evalh:" and rs.judge_cache is False and rs.judge_cache_ttl_s == 604800
    assert rs.run_lock_ttl_s == 120
    assert isinstance(build_judge(STUB), StandInJudge)
    assert isinstance(build_judge({**STUB, "REDIS_URL": "redis://localhost:6379/4"}), CachedJudge)


def test_migrations_are_numbered_and_ordered(tmp_path):
    migs = discover()
    assert [(x.version, x.name) for x in migs] == [(1, "results_store"), (2, "case_pass_rate_trend")]
    assert "CREATE TABLE trials" in migs[0].sql and "jsonb_path_ops" in migs[0].sql
    assert "CREATE VIEW case_pass_rate_trend" in migs[1].sql and len(migs[0].checksum) == 64
    (tmp_path / "1_bad.sql").write_text("select 1")
    with pytest.raises(MigrationError, match="NNN_description"):
        discover(tmp_path)


def test_messages_carry_what_the_sink_needs(demo_suite):
    results, bus, settings = run_on_memory_bus(demo_suite, "demo", lambda n: build_target(n, STUB),
                                               StandInJudge(), workers=2, seed=7)
    done = [m.decode(m.TRIAL_COMPLETED, r.value(), r.headers()) for r in bus.records(settings.results_topic)]
    assert len(done) == 54 and {(d["suite"], d["target"]) for d in done} == {("support-agent", "demo")}
    publish_run_completed(settings, bus, results, transport="memory", gate_passed=True, gate_failures=[],
                          baseline="baselines/support_agent.json", git_sha="abc1234", branch="main")
    rec = bus.records(settings.runs_topic)[0]
    run = m.decode(m.RUN_COMPLETED, rec.value(), rec.headers())
    assert run["branch"] == "main" and len(run["cases"]) == 18 and run["distributed"]["received"] == 54
    assert {c["id"]: c["passed"] for c in run["cases"]}["refund-eligible"] == 3


class FakeStore:
    def __init__(self, fail: bool = False, errors=()):
        self.fail, self.batches = fail, []
        self.errors = list(errors)  # raised by the first calls, one each

    def apply_messages(self, items):
        if self.errors:
            raise self.errors.pop(0)
        if any(t == m.TRIAL_COMPLETED and p["case_id"] == "refused" for t, p in items):
            raise psycopg.errors.UntranslatableCharacter("unsupported Unicode escape sequence")
        if self.fail:
            raise RuntimeError("database down")
        self.batches.append(items)
        return SaveCounts(trials_inserted=sum(t == m.TRIAL_COMPLETED for t, _ in items))


def _bus_with_results():
    bus = MemoryBus()
    results, bus, settings = run_on_memory_bus(MINI, "demo", lambda n: build_target(n, STUB), StandInJudge(),
                                               workers=1, seed=7, bus=bus)
    publish_run_completed(settings, bus, results, transport="memory", gate_passed=None, gate_failures=[],
                          baseline=None, git_sha=None)
    return bus, settings


MINI = parse_suite({"suite": "mini", "trials": 2, "cases": [
    {"id": "status", "input": "Where is my order QM-1001?", "checks": [{"type": "tool_called", "tool": "lookup_order"}]},
    {"id": "refund", "input": "Please refund order QM-1002.", "judge": {"rubric": "Says it is `eligible`."}}]})


def test_sink_commits_offsets_only_after_the_store_write():
    bus, settings = _bus_with_results()
    bus.producer({}).produce(settings.results_topic, value=b"{not json", key=b"x", headers=[("schema-version", b"1")])
    store = FakeStore()
    sink = ResultsSink(settings, bus, store, group_id="sink-ok", exit_when_idle_s=0.3, poll_timeout_s=0.05,
                       log=lambda _: None)
    stats = sink.run()
    written = [t for b in store.batches for t, _ in b]
    assert written.count(m.TRIAL_COMPLETED) == 4 and written.count(m.RUN_COMPLETED) == 1
    assert stats.rejected == 1 and stats.messages == 6
    ends = {}
    for topic in (settings.results_topic, settings.runs_topic):
        for r in bus.records(topic):
            ends[(topic, r.partition())] = r.offset() + 1
    assert bus.committed("sink-ok") == ends


def test_sink_commits_nothing_when_the_database_write_fails():
    bus, settings = _bus_with_results()
    sink = ResultsSink(settings, bus, FakeStore(fail=True), group_id="sink-fail", exit_when_idle_s=0.3,
                       poll_timeout_s=0.05, log=lambda _: None)
    with pytest.raises(RuntimeError, match="database down"):
        sink.run()
    assert bus.committed("sink-fail") == {}


def test_heartbeat_and_healthcheck(tmp_path):
    hb_file = tmp_path / "hb"
    env = {"EVALH_HEARTBEAT_FILE": str(hb_file)}
    assert health.check(env, 60)[0] is False
    health.Heartbeat.from_env(env).beat()
    ok, line = health.check(env, 60)
    assert ok and line.startswith("ok: last heartbeat")
    old = time.time() - 600
    import os

    os.utime(hb_file, (old, old))
    assert health.check(env, 60)[0] is False
    assert main(["healthcheck", "--max-age", "60"], env) == 1
    assert main(["healthcheck"], {}) == 0


def test_cli_usage_errors_for_store_options(tmp_path, capsys):
    assert main(["run", str(SUITE_PATH), "--out", str(tmp_path), "--baseline-from-db"], STUB) == 2
    assert "--baseline-from-db needs DATABASE_URL" in capsys.readouterr().err
    assert main(["compare", str(tmp_path / "x.json")], STUB) == 2
    assert main(["trend", "support-agent", "--by-case", "--source", "kafka"], STUB) == 2
    assert main(["migrate"], STUB) == 2 and "migrate needs DATABASE_URL" in capsys.readouterr().err
    assert main(["judge-cache", "stats"], STUB) == 2


def make_sink(settings, bus, store, group, logs=None):
    return ResultsSink(settings, bus, store, group_id=group, exit_when_idle_s=0.3, poll_timeout_s=0.05,
                       log=logs.append if logs is not None else lambda _: None)


def test_sink_waits_out_a_database_outage_and_loses_nothing(monkeypatch):
    monkeypatch.setattr("evalh.store.sink.OUTAGE_WAIT_S", (0.01, 0.02))
    bus, settings = _bus_with_results()
    outage = [psycopg.OperationalError("connection refused"), psycopg.errors.AdminShutdown("terminating connection")]
    store, logs = FakeStore(errors=outage), []
    stats = make_sink(settings, bus, store, "sink-outage", logs).run()
    assert [t for b in store.batches for t, _ in b].count(m.TRIAL_COMPLETED) == 4
    assert (stats.rejected, stats.messages) == (0, 5) and sum(bus.committed("sink-outage").values()) == 5
    assert sum("database unavailable, trying again" in line for line in logs) == 2


def test_sink_that_waited_too_long_ends_without_a_commit(monkeypatch):
    """After a changed password or host only a new start, which reads DATABASE_URL again, brings it back."""
    monkeypatch.setattr("evalh.store.sink.OUTAGE_WAIT_S", (0.01, 0.02))
    monkeypatch.setattr("evalh.store.sink.OUTAGE_LIMIT_S", 0.2, raising=False)
    bus, settings = _bus_with_results()
    sink = make_sink(settings, bus, FakeStore(errors=[psycopg.OperationalError("no such login")] * 300), "sink-long")
    with pytest.raises(psycopg.OperationalError, match="no such login"):
        sink.run()
    assert bus.committed("sink-long") == {}


def test_sink_told_to_stop_during_an_outage_commits_nothing(monkeypatch):
    monkeypatch.setattr("evalh.store.sink.OUTAGE_WAIT_S", (30.0, 30.0))
    bus, settings = _bus_with_results()
    sink = make_sink(settings, bus, FakeStore(errors=[psycopg.OperationalError("down")] * 99), "sink-stop")
    t = threading.Thread(target=sink.run, daemon=True)
    t.start()
    time.sleep(0.3)
    sink.stop_event.set()
    t.join(20)
    assert not t.is_alive() and bus.committed("sink-stop") == {}


def test_sink_rejects_the_one_record_postgres_can_never_hold():
    bus, settings = _bus_with_results()
    rec = bus.records(settings.results_topic)[0]
    bad = m.decode(m.TRIAL_COMPLETED, rec.value(), rec.headers())
    value, headers = m.encode(m.TRIAL_COMPLETED, {**bad, "case_id": "refused"}, producer_id="t")
    bus.producer({}).produce(settings.results_topic, value=value, key=rec.key(), headers=headers)
    store, logs = FakeStore(), []
    stats = make_sink(settings, bus, store, "sink-refused", logs).run()
    assert stats.rejected == 1 and [t for b in store.batches for t, _ in b].count(m.TRIAL_COMPLETED) == 4
    assert sum(bus.committed("sink-refused").values()) == 6
    assert any("Postgres cannot hold it" in line for line in logs)


@pytest.mark.parametrize("url", [
    "host=h user=u password=s3cret dbname=d", "postgresql://h/db?user=u&password=s3cret", "postgresql://:s3cret@h/db",
    "postgresql://u:s3cret@h/db", "postgresql://u:s3%40cret@h/db"])
def test_no_form_of_the_database_password_is_printed(url):
    text = DbSettings.from_env({"DATABASE_URL": url}).describe()
    assert "s3" not in text and "cret" not in text and "h" in text


def test_a_database_url_with_an_unescaped_at_sign_is_refused_without_quoting_it():
    with pytest.raises(ValueError, match="%40") as err:
        DbSettings.from_env({"DATABASE_URL": "postgresql://u:p@ss@h/db"})
    assert "ss@h" not in str(err.value)


def test_timeouts_of_the_database_url_win_over_the_defaults():
    plain = DbSettings.from_env({"DATABASE_URL": "postgresql://u@h/db"}).connection_kwargs()
    assert plain["tcp_user_timeout"] == 30_000 and plain["keepalives_idle"] == 30
    own = DbSettings.from_env({"DATABASE_URL": "postgresql://u@h/db?keepalives_idle=5"}).connection_kwargs()
    assert "keepalives_idle" not in own


def test_judge_cache_key_differs_per_server():
    def judge(base):
        return build_judge({"OPENAI_API_KEY": "k", "OPENAI_BASE_URL": base, "REDIS_URL": "redis://localhost:1/0"})

    keys = {judge(base).key(SPEC, "m", "a") for base in ("", "https://one.test/v1", "https://two.test/v1")}
    assert len(keys) == 3


@pytest.mark.parametrize("entry", ['{"score": 9, "reason": "x"}', '{"score": null, "reason": "x"}', "[]", "nope"])
def test_a_cached_verdict_that_is_not_one_is_a_miss(entry):
    redis = FakeRedis()
    judge = CachedJudge(StandInJudge(), redis, prefix="t:", ttl_s=60)
    redis.data[judge.key(SPEC, "m", "It is eligible for a refund.")] = entry.encode()
    result = judge.grade(SPEC, "m", "It is eligible for a refund.")
    assert result.cache == "miss" and result.score == 5


def test_run_lock_renewal_ends(monkeypatch):
    class Scripts:
        calls = 0

        def register_script(self, lua):
            def run(keys, args):
                Scripts.calls += 1
                return 1
            return run

    monkeypatch.setattr("evalh.run_lock.MAX_HOLD_S", 0.5)
    lock = RunLock(Scripts(), "k", owner="o")
    lock.ttl_s = 0.15
    lock.start_renewal()
    lock._thread.join(20)
    assert not lock._thread.is_alive() and 0 < Scripts.calls <= 10


def test_text_postgres_and_json_cannot_hold_is_replaced():
    assert storable({"a\x00": ["x\ud800", float("nan"), 1.5, None]}) == {"a\ufffd": ["x\ufffd", "nan", 1.5, None]}
