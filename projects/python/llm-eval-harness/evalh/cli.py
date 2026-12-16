"""Command line: python -m evalh run | compare | baseline | validate | worker | trend | topics."""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from . import gate, report
from .distributed.kafka_client import DeliveryError, KafkaSettings, KafkaUnavailable
from .distributed.messages import MessageError
from .llm import LLMError
from .runner import run_suite
from .suite import SuiteError, load_suite
from .wiring import build_judge, build_target

EXIT_OK, EXIT_GATE_FAILED, EXIT_USAGE, EXIT_KAFKA = 0, 1, 2, 3
TRANSPORTS = ("local", "memory", "kafka")


def _add_run_options(p: argparse.ArgumentParser) -> None:
    p.add_argument("--target", help="demo, demo-regressed or an http(s) URL (default: the suite's target)")
    p.add_argument("--trials", type=int, help="trials per case (default: the suite's trials)")
    p.add_argument("--concurrency", type=int, default=4, help="trials run in parallel (default 4)")
    p.add_argument("--seed", type=int, default=7, help="base seed for per-trial seeds (default 7)")
    p.add_argument("--transport", choices=TRANSPORTS, default="local",
                   help="local: in-process thread pool (default); kafka: publish trials to workers over Kafka; "
                        "memory: coordinator and workers in this process over an in-memory bus")
    p.add_argument("--workers", type=int, default=2, help="workers started by the memory transport (default 2)")
    p.add_argument("--timeout", type=float, default=600.0,
                   help="kafka/memory: seconds to wait for all results before marking the rest as errors")


def _add_gate_options(p: argparse.ArgumentParser) -> None:
    d = gate.GateThresholds()
    p.add_argument("--max-pass-rate-drop", type=float, default=d.max_pass_rate_drop,
                   help=f"allowed absolute drop in pass rate (default {d.max_pass_rate_drop})")
    p.add_argument("--max-judge-drop", type=float, default=d.max_judge_drop,
                   help=f"allowed drop in mean judge score (default {d.max_judge_drop})")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="evalh", description="Evaluate AI agents against YAML suites.")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="run a suite, write reports, optionally gate against a baseline")
    run.add_argument("suite")
    _add_run_options(run)
    run.add_argument("--out", default="reports", help="directory for results.json, summary.md, junit.xml")
    run.add_argument("--baseline", help="baseline JSON to gate against; exit 1 on regression")
    _add_gate_options(run)

    cmp_ = sub.add_parser("compare", help="gate an existing results.json against a baseline")
    cmp_.add_argument("results")
    cmp_.add_argument("baseline")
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

    tr = sub.add_parser("trend", help="print the pass-rate and judge-score history of a suite from Kafka")
    tr.add_argument("suite_name", help="suite name as in the suite file (for example support-agent)")
    tr.add_argument("--last", type=int, help="show only the last N runs")

    sub.add_parser("topics", help="create the Kafka topics (existing ones are left alone)")
    return parser


def _load_json(path: str) -> dict[str, Any]:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise SuiteError(f"{path}: file not found") from None
    except json.JSONDecodeError as exc:
        raise SuiteError(f"{path}: invalid JSON: {exc}") from None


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


def _gate(results: dict[str, Any], baseline_path: str, args: argparse.Namespace) -> gate.GateResult:
    thr = gate.GateThresholds(args.max_pass_rate_drop, args.max_judge_drop)
    return gate.compare(results, _load_json(baseline_path), thr)


def _step_summary(env: Mapping[str, str], markdown: str) -> None:
    path = env.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(markdown + "\n")


def cmd_run(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    results = _execute(args, env)
    print(report.console_summary(results))
    gate_result = _gate(results, args.baseline, args) if args.baseline else None
    gate_md = gate.format_markdown(gate_result, args.baseline) if gate_result else None
    paths = report.write_reports(results, Path(args.out), gate_md)
    print(f"\nReports: {', '.join(str(p) for p in paths)}")
    _step_summary(env, report.markdown_summary(results, gate_md))
    if gate_result is not None:
        print("\n" + gate.format_text(gate_result, args.baseline))
    if args.transport != "local":
        _publish_run(args, env, results, gate_result)
    if gate_result is None:
        return EXIT_OK
    return EXIT_OK if gate_result.passed else EXIT_GATE_FAILED


def _publish_run(args: argparse.Namespace, env: Mapping[str, str], results: dict[str, Any],
                 gate_result: gate.GateResult | None) -> None:
    """run.completed for the trend topic. Best effort: a failure here never changes the gate's exit code."""
    from .distributed.coordinator import publish_run_completed

    try:
        part, offset = publish_run_completed(
            args._settings, args._bus, results, transport=args.transport,
            gate_passed=None if gate_result is None else gate_result.passed,
            gate_failures=gate_result.failures if gate_result else [], baseline=args.baseline,
            git_sha=env.get("GIT_SHA") or env.get("GITHUB_SHA") or None)
        print(f"\nPublished run.completed to {args._settings.runs_topic} (partition {part}, offset {offset})")
    except (DeliveryError, KafkaUnavailable, MessageError) as exc:
        print(f"warning: run.completed not published: {exc}", file=sys.stderr)


def cmd_compare(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    result = _gate(_load_json(args.results), args.baseline, args)
    print(gate.format_text(result, args.baseline))
    _step_summary(env, gate.format_markdown(result, args.baseline))
    return EXIT_OK if result.passed else EXIT_GATE_FAILED


def cmd_baseline(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    if args.from_results:
        results = _load_json(args.from_results)
    elif args.suite:
        results = _execute(args, env)
        print(report.console_summary(results))
    else:
        raise SuiteError("baseline needs a suite to run or --from-results")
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
                    worker_id=args.worker_id, options=opts)
    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, lambda *_: worker.stop_event.set())
    print(f"worker {worker.worker_id}: consuming {settings.trials_topic} in group {settings.worker_group} "
          f"from {settings.bootstrap_servers}", file=sys.stderr, flush=True)
    worker.run()
    return EXIT_OK


def cmd_trend(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    from .distributed.kafka_client import ConfluentFactory
    from .distributed.trend import format_trend, read_runs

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


COMMANDS = {"run": cmd_run, "compare": cmd_compare, "baseline": cmd_baseline, "validate": cmd_validate,
            "worker": cmd_worker, "trend": cmd_trend, "topics": cmd_topics}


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
