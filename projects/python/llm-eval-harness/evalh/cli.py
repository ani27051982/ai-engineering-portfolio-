# Author: Animesh Kumar Dubey

"""Command line: python -m evalh run | compare | baseline | validate | worker | trend | topics | migrate |
results-sink | judge-cache | healthcheck | serve."""

from __future__ import annotations

import argparse
import json
import math
import os
import signal
import sys
import threading
import traceback
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psycopg

from . import gate, health, report
from .distributed.kafka_client import DeliveryError, KafkaSettings, KafkaUnavailable
from .distributed.messages import MessageError
from .llm import LLMError
from .redis_support import RedisSettings, make_client
from .run_lock import RunLock, RunLockHeld, lock_key
from .runner import run_suite
from .store.db import DbSettings, StoreError
from .store.migrate import MigrationError
from .store.results_store import ResultsStore
from .suite import SuiteError, load_suite
from .wiring import build_judge, build_target

# 1 means one thing only: the gate compared and said no. Whatever kept it from comparing has a code of its own.
EXIT_OK, EXIT_GATE_FAILED, EXIT_USAGE, EXIT_KAFKA, EXIT_LOCKED, EXIT_STORE, EXIT_CRASHED = 0, 1, 2, 3, 4, 5, 6
TRANSPORTS = ("local", "memory", "kafka")


def _at_least(least: int, most: int = 2**63 - 1) -> Callable[[str], int]:
    def parse(raw: str) -> int:
        value = int(raw)
        if not least <= value <= most:
            raise argparse.ArgumentTypeError(f"must be from {least} to {most}, got {value}")
        return value

    parse.__name__ = "int"  # argparse names the type in "invalid int value"
    return parse


def _between(least: float, most: float) -> Callable[[str], float]:
    """A finite number in a range; with nan or inf as a limit the gate would mean nothing."""
    def parse(raw: str) -> float:
        value = float(raw)
        if not math.isfinite(value) or not least <= value <= most:
            raise argparse.ArgumentTypeError(f"must be from {least:g} to {most:g}, got {raw}")
        return value

    parse.__name__ = "float"
    return parse


def _add_run_options(p: argparse.ArgumentParser) -> None:
    p.add_argument("--target", help="demo, demo-regressed or an http(s) URL (default: the suite's target)")
    p.add_argument("--trials", type=_at_least(1, 100_000), help="trials per case (default: the suite's trials)")
    p.add_argument("--concurrency", type=_at_least(1, 1000), default=4, help="trials run in parallel (default 4)")
    p.add_argument("--seed", type=_at_least(-2**63), default=7, help="base seed for per-trial seeds (default 7)")
    p.add_argument("--transport", choices=TRANSPORTS, default="local",
                   help="local: in-process thread pool (default); kafka: publish trials to workers over Kafka; "
                        "memory: coordinator and workers in this process over an in-memory bus")
    p.add_argument("--workers", type=_at_least(1, 1000), default=2,
                   help="workers started by the memory transport (default 2)")
    p.add_argument("--timeout", type=_between(0.001, 7 * 24 * 3600), default=600.0,
                   help="kafka/memory: seconds to wait for all results before marking the rest as errors")


def _add_db_baseline_options(p: argparse.ArgumentParser) -> None:
    p.add_argument("--baseline-from-db", action="store_true",
                   help="gate against the latest passing run of the suite on --baseline-branch in Postgres, the "
                        "same target first (needs DATABASE_URL), instead of a baseline file")
    p.add_argument("--baseline-branch", default="main", help="branch for --baseline-from-db (default main)")


def _add_gate_options(p: argparse.ArgumentParser) -> None:
    d = gate.GateThresholds()
    p.add_argument("--max-pass-rate-drop", type=_between(0, 1), default=d.max_pass_rate_drop,
                   help=f"allowed absolute drop in pass rate (default {d.max_pass_rate_drop})")
    p.add_argument("--max-judge-drop", type=_between(0, 4), default=d.max_judge_drop,
                   help=f"allowed drop in mean judge score (default {d.max_judge_drop})")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="evalh", description="Evaluate AI agents against YAML suites.")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="run a suite, write reports, optionally gate against a baseline")
    run.add_argument("suite")
    _add_run_options(run)
    run.add_argument("--out", default="reports", help="directory for results.json, summary.md, junit.xml")
    run.add_argument("--baseline", help="baseline JSON to gate against; exit 1 on regression")
    _add_db_baseline_options(run)
    run.add_argument("--store", choices=("auto", "direct", "none"), default="auto",
                     help="with DATABASE_URL: auto writes the run to Postgres from this process for the local and "
                          "memory transports and leaves kafka runs to `evalh results-sink`; direct always writes "
                          "from this process; none never writes")
    _add_gate_options(run)

    cmp_ = sub.add_parser("compare", help="gate an existing results.json against a baseline")
    cmp_.add_argument("results")
    cmp_.add_argument("baseline", nargs="?", help="baseline JSON (or use --baseline-from-db)")
    _add_db_baseline_options(cmp_)
    _add_gate_options(cmp_)

    base = sub.add_parser("baseline", help="write a baseline from a fresh run or from results.json")
    base.add_argument("suite", nargs="?", help="suite to run (omit with --from-results)")
    _add_run_options(base)
    base.add_argument("--from-results", help="use an existing results.json instead of running")
    base.add_argument("--out", required=True, help="baseline file to write")

    val = sub.add_parser("validate", help="validate suite files")
    val.add_argument("suites", nargs="+")

    wk = sub.add_parser("worker", help="consume trial requests from Kafka, run and score them, publish results")
    wk.add_argument("--worker-id", help="id written into results (default: hostname-pid)")
    wk.add_argument("--max-attempts", type=int, default=3, help="agent calls per trial before dead-lettering (3)")
    wk.add_argument("--backoff", type=float, default=0.5, help="first retry delay in seconds, doubled per retry")
    wk.add_argument("--exit-when-idle", type=float, help="exit after this many seconds without a request")
    wk.add_argument("--stats-interval", type=float, default=30.0, help="seconds between stats lines (30)")

    tr = sub.add_parser("trend", help="print the pass-rate and judge-score history of a suite")
    tr.add_argument("suite_name", help="suite name as in the suite file (for example support-agent)")
    tr.add_argument("--last", type=_at_least(1), help="show only the last N runs")
    tr.add_argument("--source", choices=("auto", "postgres", "kafka"), default="auto",
                    help="auto: Postgres when DATABASE_URL is set, otherwise the evalh.runs topic")
    tr.add_argument("--by-case", action="store_true",
                    help="also print the per-case pass-rate trend (the case_pass_rate_trend view; Postgres only)")

    sub.add_parser("topics", help="create the Kafka topics (existing ones are left alone)")

    mg = sub.add_parser("migrate", help="apply the Postgres migrations (needs DATABASE_URL)")
    mg.add_argument("--status", action="store_true", help="list applied and pending migrations, change nothing")

    sk = sub.add_parser("results-sink", help="persist trial.completed and run.completed from Kafka to Postgres")
    sk.add_argument("--batch-size", type=int, default=200, help="messages per database transaction (200)")
    sk.add_argument("--exit-when-idle", type=float, help="exit after this many seconds without a message")
    sk.add_argument("--stats-interval", type=float, default=30.0, help="seconds between stats lines (30)")

    jc = sub.add_parser("judge-cache", help="show or clear the Redis judge-result cache (needs REDIS_URL)")
    jc.add_argument("action", choices=("stats", "clear"))

    hc = sub.add_parser("healthcheck", help="exit 0 if the heartbeat file (EVALH_HEARTBEAT_FILE) is fresh")
    hc.add_argument("--max-age", type=float, default=120.0, help="seconds since the last heartbeat (120)")

    sv = sub.add_parser("serve", help="read-only HTTP API over the run history (for the Eval Dashboard)")
    sv.add_argument("--host", default="127.0.0.1", help="address to listen on (default 127.0.0.1)")
    sv.add_argument("--port", type=int, default=8000, help="port to listen on (default 8000)")
    return parser


def _load_run(path: str, what: str) -> dict[str, Any]:
    """A results.json or a baseline file, complete enough to be compared; exit 2 otherwise."""
    if not path.strip():
        raise ValueError(f"the path of {what} is empty (an unset variable?)")
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise SuiteError(f"{path}: file not found") from None
    except (json.JSONDecodeError, RecursionError) as exc:
        raise SuiteError(f"{path}: invalid JSON: {exc}") from None
    except (OSError, UnicodeDecodeError) as exc:
        raise SuiteError(f"{path}: cannot be read: {exc}") from None
    return gate.check_run(data, f"{what} {path}")


def _execute(args: argparse.Namespace, env: Mapping[str, str]) -> dict[str, Any]:
    suite = load_suite(args.suite)
    target_name = args.target or suite.target
    if args.transport == "local":
        target, agent_label = build_target(target_name, env)
        return run_suite(suite, target, build_judge(env), trials=args.trials, concurrency=args.concurrency,
                         seed=args.seed, agent_llm=agent_label)
    if args.transport == "memory":
        from .distributed.cluster import run_on_memory_bus
        from .distributed.worker import target_factory_from_env

        build_target(target_name, env)  # fail fast (exit 2) on an unknown target or a missing key
        results, bus, settings = run_on_memory_bus(
            suite, target_name, target_factory_from_env(env), build_judge(env), workers=max(1, args.workers),
            trials=args.trials, seed=args.seed, timeout_s=args.timeout)
        args._bus, args._settings = bus, settings
        return results
    from .distributed.coordinator import Coordinator
    from .distributed.kafka_client import ConfluentFactory

    settings = KafkaSettings.from_env(env)
    factory = ConfluentFactory()
    args._bus, args._settings = factory, settings
    coordinator = Coordinator(settings, factory, transport="kafka",
                              log=lambda line: print(line, file=sys.stderr, flush=True))
    return coordinator.run(suite, target_name, trials=args.trials, seed=args.seed, timeout_s=args.timeout)


def _gate(results: dict[str, Any], baseline: dict[str, Any], args: argparse.Namespace) -> gate.GateResult:
    thr = gate.GateThresholds(args.max_pass_rate_drop, args.max_judge_drop)
    return gate.compare(results, baseline, thr)


def git_sha(env: Mapping[str, str]) -> str | None:
    return env.get("GIT_SHA") or env.get("GITHUB_SHA") or None


def git_branch(env: Mapping[str, str]) -> str | None:
    # GITHUB_HEAD_REF is the source branch of a pull request; GITHUB_REF_NAME the branch of a push.
    return env.get("GIT_BRANCH") or env.get("GITHUB_HEAD_REF") or env.get("GITHUB_REF_NAME") or None


def _open_store(env: Mapping[str, str], what: str) -> ResultsStore:
    db = DbSettings.from_env(env)
    if db is None:
        raise ValueError(f"{what} needs DATABASE_URL (for example postgresql://user:pass@localhost:5432/eval_harness)")
    return ResultsStore.open(db)


def _resolve_baseline(args: argparse.Namespace, suite: str, target: str,
                      store: ResultsStore | None) -> tuple[dict[str, Any] | None, str | None]:
    """The baseline to gate against and how to name it: a file, the latest passing run in Postgres, or none."""
    if args.baseline is not None and args.baseline_from_db:
        raise ValueError("use either a baseline file or --baseline-from-db, not both")
    if args.baseline is not None:  # an empty path is a mistake, never "no gate asked for"
        return _load_run(args.baseline, "the baseline"), args.baseline
    if not args.baseline_from_db:
        return None, None
    assert store is not None
    found = store.latest_passing_baseline(suite, args.baseline_branch, target)
    if found is None:
        raise ValueError(f"no complete passing run of suite {suite!r} on branch {args.baseline_branch!r} in Postgres; "
                         "gate against a baseline file until one has been recorded")
    return found


@contextmanager
def _run_lock(env: Mapping[str, str], suite: str) -> Iterator[None]:
    """SET NX EX lock on (suite, git sha) when REDIS_URL is set. Best effort: Redis down means no lock."""
    rs, sha = RedisSettings.from_env(env), git_sha(env)
    if rs is None:
        yield
        return
    if sha is None:
        print("note: run lock skipped: set GIT_SHA (or GITHUB_SHA) to lock the suite per commit", file=sys.stderr)
        yield
        return
    lock = RunLock(make_client(rs), lock_key(rs.prefix, suite, sha), rs.run_lock_ttl_s)
    try:
        lock.__enter__()
    except RunLockHeld:
        raise
    except Exception as exc:  # redis.ConnectionError and friends
        print(f"warning: run lock not taken, Redis unavailable: {type(exc).__name__}: {exc}", file=sys.stderr)
        yield
        return
    print(f"Run lock {lock.key} taken (ttl {lock.ttl_s} s, renewed while running)", file=sys.stderr)
    try:
        yield
    finally:
        try:
            lock.release()
        except Exception as exc:
            print(f"warning: run lock not released (expires by itself): {exc}", file=sys.stderr)


def _step_summary(env: Mapping[str, str], markdown: str) -> None:
    path = env.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(markdown + "\n")


def cmd_run(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    suite = load_suite(args.suite)
    suite_name = suite.suite
    db = DbSettings.from_env(env)
    persist = db is not None and (args.store == "direct" or (args.store == "auto" and args.transport != "kafka"))
    if args.baseline_from_db and db is None:
        raise ValueError("--baseline-from-db needs DATABASE_URL")
    store = ResultsStore.open(db) if db is not None and (persist or args.baseline_from_db) else None
    try:
        if persist:
            assert store is not None
            store.migrate()  # idempotent; fails fast before any agent call when the database is unreachable
        baseline, baseline_ref = _resolve_baseline(args, suite_name, args.target or suite.target, store)
        with _run_lock(env, suite_name):
            return _run_and_report(args, env, baseline, baseline_ref, store if persist else None,
                                   sink_note=db is not None and not persist and args.store == "auto")
    finally:
        if store is not None:
            store.close()


def _run_and_report(args: argparse.Namespace, env: Mapping[str, str], baseline: dict[str, Any] | None,
                    baseline_ref: str | None, store: ResultsStore | None, sink_note: bool) -> int:
    results = _execute(args, env)
    print(report.console_summary(results))
    gate_result = _gate(results, baseline, args) if baseline is not None else None
    gate_md = gate.format_markdown(gate_result, baseline_ref or "baseline") if gate_result else None
    paths = report.write_reports(results, Path(args.out), gate_md)
    print(f"\nReports: {', '.join(str(p) for p in paths)}")
    _step_summary(env, report.markdown_summary(results, gate_md))
    if gate_result is not None:
        print("\n" + gate.format_text(gate_result, baseline_ref or "baseline"))
    if store is not None:
        _save_run(store, args, env, results, gate_result, baseline_ref)
    elif sink_note:
        from .store.sink import SINK_GROUP

        print(f"\nPostgres: this kafka run is stored by `evalh results-sink` (consumer group "
              f"{env.get('EVALH_SINK_GROUP', SINK_GROUP)}) from {args._settings.results_topic} and "
              f"{args._settings.runs_topic}")
    if args.transport != "local":
        _publish_run(args, env, results, gate_result, baseline_ref)
    if gate_result is None:
        return EXIT_OK
    return EXIT_OK if gate_result.passed else EXIT_GATE_FAILED


def _save_run(store: ResultsStore, args: argparse.Namespace, env: Mapping[str, str], results: dict[str, Any],
              gate_result: gate.GateResult | None, baseline_ref: str | None) -> None:
    from .distributed.coordinator import new_run_id

    run_id = results.get("distributed", {}).get("run_id") or new_run_id()
    counts = store.save_run(
        results, run_id=run_id, transport=args.transport, git_sha=git_sha(env), branch=git_branch(env),
        gate_passed=None if gate_result is None else gate_result.passed,
        gate_failures=gate_result.failures if gate_result else None,
        gate_metrics=gate_result.metrics if gate_result else None, baseline_ref=baseline_ref)
    verdict = "no gate verdict" if gate_result is None else f"gate verdict {'PASS' if gate_result.passed else 'FAIL'}"
    print(f"\nStored run {run_id} in Postgres (schema {store.schema}): {counts.case_results} case results, "
          f"{counts.trials_inserted} trials, {counts.judge_scores} judge scores, {verdict}")


def _publish_run(args: argparse.Namespace, env: Mapping[str, str], results: dict[str, Any],
                 gate_result: gate.GateResult | None, baseline_ref: str | None) -> None:
    """run.completed for the trend topic. Best effort: a failure here never changes the gate's exit code."""
    from .distributed.coordinator import publish_run_completed

    try:
        part, offset = publish_run_completed(
            args._settings, args._bus, results, transport=args.transport,
            gate_passed=None if gate_result is None else gate_result.passed,
            gate_failures=gate_result.failures if gate_result else [],
            gate_metrics=gate_result.metrics if gate_result else None, baseline=baseline_ref,
            git_sha=git_sha(env), branch=git_branch(env))
        print(f"\nPublished run.completed to {args._settings.runs_topic} (partition {part}, offset {offset})")
    except (DeliveryError, KafkaUnavailable, MessageError) as exc:
        print(f"warning: run.completed not published: {exc}", file=sys.stderr)


def cmd_compare(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    results = _load_run(args.results, "the run")
    if args.baseline is None and not args.baseline_from_db:
        raise ValueError("compare needs a baseline file or --baseline-from-db")
    store = _open_store(env, "--baseline-from-db") if args.baseline_from_db else None
    try:
        baseline, ref = _resolve_baseline(args, results["suite"], str(results.get("target") or ""), store)
    finally:
        if store is not None:
            store.close()
    assert baseline is not None and ref is not None
    result = _gate(results, baseline, args)
    print(gate.format_text(result, ref))
    _step_summary(env, gate.format_markdown(result, ref))
    return EXIT_OK if result.passed else EXIT_GATE_FAILED


def cmd_baseline(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    if args.from_results is not None:
        results = _load_run(args.from_results, "the run")
    elif args.suite:
        results = _execute(args, env)
        print(report.console_summary(results))
    else:
        raise SuiteError("baseline needs a suite to run or --from-results")
    holes = gate.holes(results)
    if holes:  # a case that failed because nothing was measured would never count as regressed again
        raise ValueError(f"no baseline written, the run is incomplete: {'; '.join(holes)}")
    base = report.to_baseline(results)
    report.write_json(base, Path(args.out))
    s = base["summary"]
    print(f"\nWrote baseline {args.out}: pass rate {s['pass_rate']:.3f}, "
          f"mean judge score {s['mean_judge_score']}, {s['cases']} cases")
    return EXIT_OK


def cmd_validate(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    for path in args.suites:
        suite = load_suite(path)
        critical = sum(c.critical for c in suite.cases)
        checks = sum(len(c.checks) for c in suite.cases)
        judged = sum(c.judge is not None for c in suite.cases)
        print(f"{path}: ok, suite '{suite.suite}', {len(suite.cases)} cases ({critical} critical), "
              f"{checks} checks, {judged} judged")
    return EXIT_OK


def cmd_worker(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    from .distributed.kafka_client import ConfluentFactory
    from .distributed.worker import Worker, WorkerOptions, target_factory_from_env

    settings = KafkaSettings.from_env(env)
    opts = WorkerOptions(max_attempts=max(1, args.max_attempts), backoff_s=args.backoff,
                         exit_when_idle_s=args.exit_when_idle, stats_interval_s=args.stats_interval)
    worker = Worker(settings, ConfluentFactory(), target_factory_from_env(env), build_judge(env),
                    worker_id=args.worker_id, options=opts, heartbeat=health.Heartbeat.from_env(env))
    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, lambda *_: worker.stop_event.set())
    print(f"worker {worker.worker_id}: consuming {settings.trials_topic} in group {settings.worker_group} "
          f"from {settings.bootstrap_servers}", file=sys.stderr, flush=True)
    worker.run()
    return EXIT_OK


def cmd_trend(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    from .distributed.kafka_client import ConfluentFactory
    from .distributed.trend import TrendScan, format_case_trend, format_trend, read_runs

    source = args.source
    if source == "auto":
        source = "postgres" if env.get("DATABASE_URL") else "kafka"
    if args.by_case and source != "postgres":
        raise ValueError("--by-case reads the case_pass_rate_trend view: it needs DATABASE_URL")
    if source == "postgres":
        with _open_store(env, "trend --source postgres") as store:
            runs = store.run_history(args.suite_name)
            print(format_trend(args.suite_name, TrendScan(runs=runs), f"Postgres (schema {store.schema})", args.last))
            if args.by_case:
                print("\n" + format_case_trend(args.suite_name, store.case_trend(args.suite_name, args.last or 5)))
        return EXIT_OK
    settings = KafkaSettings.from_env(env)
    scan = read_runs(settings, ConfluentFactory(), args.suite_name)
    print(format_trend(args.suite_name, scan, settings.runs_topic, args.last))
    return EXIT_OK


def cmd_topics(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    from .distributed.kafka_client import ConfluentFactory, ensure_topics

    settings = KafkaSettings.from_env(env)
    for line in ensure_topics(settings, ConfluentFactory()):
        print(line)
    return EXIT_OK


def cmd_migrate(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    with _open_store(env, "migrate") as store:
        print(f"Postgres {DbSettings.from_env(env).describe()}")  # type: ignore[union-attr]
        for line in (store.migration_status() if args.status else store.migrate()):
            print(line)
    return EXIT_OK


def cmd_results_sink(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    from .distributed.kafka_client import ConfluentFactory
    from .store.sink import SINK_GROUP, ResultsSink

    settings = KafkaSettings.from_env(env)
    with _open_store(env, "results-sink") as store:
        store.migrate()
        sink = ResultsSink(settings, ConfluentFactory(), store, group_id=env.get("EVALH_SINK_GROUP", SINK_GROUP),
                           batch_size=args.batch_size, exit_when_idle_s=args.exit_when_idle,
                           stats_interval_s=args.stats_interval, heartbeat=health.Heartbeat.from_env(env))
        if threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGTERM, signal.SIGINT):
                signal.signal(sig, lambda *_: sink.stop_event.set())
        print(f"results-sink: consuming {settings.results_topic} and {settings.runs_topic} in group "
              f"{env.get('EVALH_SINK_GROUP', SINK_GROUP)} into {store.schema}", file=sys.stderr, flush=True)
        sink.run()
    return EXIT_OK


def cmd_judge_cache(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    from .judge_cache import cache_stats, clear_cache

    rs = RedisSettings.from_env(env)
    if rs is None:
        raise ValueError("judge-cache needs REDIS_URL (for example redis://localhost:6379/4)")
    client = make_client(rs)
    if args.action == "clear":
        print(f"Deleted {clear_cache(client, rs.prefix)} key(s) under {rs.prefix}judge:")
    else:
        st = cache_stats(client, rs.prefix)
        total = st["hits"] + st["misses"]
        rate = f"{st['hits'] / total:.3f}" if total else "n/a"
        print(f"Judge cache {rs.prefix}judge: {st['entries']} cached verdict(s), {st['hits']} hit(s), "
              f"{st['misses']} miss(es), hit rate {rate}, ttl {rs.judge_cache_ttl_s} s")
    return EXIT_OK


def cmd_healthcheck(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    ok, line = health.check(env, args.max_age)
    print(line)
    return EXIT_OK if ok else EXIT_GATE_FAILED


def cmd_serve(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    import uvicorn

    from .api import create_app

    app = create_app(env)
    print(f"evalh read API on http://{args.host}:{args.port} reading {app.state.source.describe()}", flush=True)
    uvicorn.run(app, host=args.host, port=args.port, log_level="info", access_log=False)
    return EXIT_OK


COMMANDS = {"run": cmd_run, "compare": cmd_compare, "baseline": cmd_baseline, "validate": cmd_validate,
            "worker": cmd_worker, "trend": cmd_trend, "topics": cmd_topics, "migrate": cmd_migrate,
            "results-sink": cmd_results_sink, "judge-cache": cmd_judge_cache, "healthcheck": cmd_healthcheck,
            "serve": cmd_serve}


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    env = os.environ if env is None else env
    try:
        return COMMANDS[args.command](args, env)
    except (SuiteError, LLMError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except (KafkaUnavailable, DeliveryError) as exc:
        print(f"error: kafka: {exc}", file=sys.stderr)
        return EXIT_KAFKA
    except RunLockHeld as exc:
        print(f"error: run lock: {exc}", file=sys.stderr)
        return EXIT_LOCKED
    except (StoreError, MigrationError, psycopg.Error) as exc:
        print(f"error: postgres: {exc}", file=sys.stderr)
        return EXIT_STORE
    except _redis_errors() as exc:
        print(f"error: redis: {exc}", file=sys.stderr)
        return EXIT_STORE
    except _kafka_errors() as exc:
        print(f"error: kafka: {exc}", file=sys.stderr)
        return EXIT_KAFKA
    except OSError as exc:  # an output directory or a summary file that cannot be written
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except Exception:  # a bug: Python would exit 1, which here means "the gate failed"
        traceback.print_exc()
        return EXIT_CRASHED


def _kafka_errors() -> tuple[type[BaseException], ...]:
    try:
        from confluent_kafka import KafkaException
    except ImportError:  # only the kafka transport needs the package
        return ()
    return (KafkaException,)


def _redis_errors() -> tuple[type[BaseException], ...]:
    import redis

    return (redis.RedisError,)
