# Command line: python -m llmobs serve | migrate | topics | online-evals | relay | healthcheck | demo |
# evals run | evals gate | alerts evaluate | sdk-fixture.
#
# Exit codes: 0 ok, 1 gate failed, 2 bad input or configuration, 3 a service is unreachable (also a
# judge model that stays down during an offline run). healthcheck uses 1 for a missing or old heartbeat.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from collections.abc import Sequence
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg

from llmobs import logging_setup
from llmobs.config import ConfigError, Scenario, SharedConfig, load_dataset
from llmobs.settings import Settings, env_flag, env_number

log = logging.getLogger("llmobs.cli")

EXIT_OK, EXIT_GATE_FAILED, EXIT_USAGE, EXIT_UNAVAILABLE = 0, 1, 2, 3
OFFLINE_VARIANTS = ("pro", "lite", "lite-v2")


def _write_json(path: str | None, data: Any) -> None:
    text = json.dumps(data, indent=2, sort_keys=False) + "\n"
    if path:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)


def _step_summary(markdown: str) -> None:
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if target:
        with open(target, "a", encoding="utf-8") as fh:
            fh.write(markdown + "\n")


# ---------------------------------------------------------------- commands


def cmd_serve(args: argparse.Namespace, settings: Settings) -> int:
    import uvicorn

    from llmobs.api import create_app
    from llmobs.platform import Platform

    if args.demo:
        # The demo day uses a simulated clock; a wall-clock alert schedule would resolve its alerts.
        settings = Settings(**{**settings.__dict__, "alerts_schedule": False})
    platform = Platform.build(settings)
    if args.demo:
        preload_demo(platform)
    uvicorn.run(create_app(platform, background=True), host=args.host, port=args.port, log_config=None, access_log=False)
    return EXIT_OK


def preload_demo(platform: Any) -> dict[str, Any]:
    """The demo day and the three offline runs, so the UI has something to show."""
    from llmobs.demo import run_demo
    from llmobs.offline import run_offline

    paths = platform.settings.paths
    items = load_dataset(paths.dataset)
    summary = run_demo(platform, Scenario.load(paths.scenario), items)
    for variant in OFFLINE_VARIANTS:
        report = run_offline(
            variant,
            items,
            platform.shared.variants,
            platform.shared.prices,
            platform.evaluators,
            platform.redactor,
            dataset_name=paths.dataset.name,
        )
        platform.store.save_run(report)
    return summary


def cmd_migrate(args: argparse.Namespace, settings: Settings) -> int:
    from llmobs.store.migrate import migrate

    if not settings.database_url:
        print("DATABASE_URL is not set; nothing to migrate", file=sys.stderr)
        return EXIT_USAGE
    applied = migrate(settings.database_url, settings.db_schema)
    print(json.dumps({"applied": applied}))
    return EXIT_OK


def cmd_topics(args: argparse.Namespace, settings: Settings) -> int:
    from llmobs.bus import ensure_topics

    if not settings.kafka_bootstrap:
        print("KAFKA_BOOTSTRAP_SERVERS is not set", file=sys.stderr)
        return EXIT_USAGE
    try:
        created = ensure_topics(
            settings.kafka_bootstrap,
            settings.kafka_prefix,
            settings.kafka_client,
            replication=int(env_number(os.environ, "LLMOBS_KAFKA_REPLICATION", 1)),
            create=not args.check_only and env_flag(os.environ, "LLMOBS_KAFKA_CREATE_TOPICS", True),
        )
    except LookupError as exc:
        print(str(exc), file=sys.stderr)
        return EXIT_UNAVAILABLE
    print(json.dumps({"created": created}))
    return EXIT_OK


def cmd_online_evals(args: argparse.Namespace, settings: Settings) -> int:
    from llmobs.bus import OnlineEvalConsumer
    from llmobs.platform import Platform

    if not settings.kafka_bootstrap:
        print("KAFKA_BOOTSTRAP_SERVERS is not set: without Kafka the collector evaluates in process", file=sys.stderr)
        return EXIT_USAGE
    platform = Platform.build(settings)
    schema = settings.paths.schemas_dir / "span.ingested.v1.schema.json"
    consumer = OnlineEvalConsumer(
        settings.kafka_bootstrap,
        settings.kafka_prefix,
        platform.online.handle,
        settings.kafka_client,
        message_schema=json.loads(schema.read_text(encoding="utf-8")),
        compression=settings.kafka_compression,
    )
    signal.signal(signal.SIGTERM, lambda *_: consumer.stop())
    log.info("online-evals consumer started", extra={"group": consumer.group})
    try:
        consumer.run(max_messages=args.max_messages, idle_timeout_s=args.idle_timeout)
    finally:
        platform.close()
    log.info("online-evals consumer stopped", extra={"processed": consumer.processed, "dead_lettered": consumer.dead_lettered})
    return EXIT_OK


def cmd_healthcheck(args: argparse.Namespace, settings: Settings) -> int:
    """Exit 0 when LLMOBS_HEARTBEAT_FILE was touched within --max-age seconds (or no file is set)."""
    path = os.environ.get("LLMOBS_HEARTBEAT_FILE")
    if not path:
        return EXIT_OK
    try:
        age = time.time() - os.stat(path).st_mtime
    except FileNotFoundError:
        print(f"no heartbeat at {path}", file=sys.stderr)
        return EXIT_GATE_FAILED
    if age > args.max_age:
        print(f"heartbeat is {age:.0f} s old (max {args.max_age} s)", file=sys.stderr)
        return EXIT_GATE_FAILED
    return EXIT_OK


def cmd_relay(args: argparse.Namespace, settings: Settings) -> int:
    from llmobs.platform import Platform

    platform = Platform.build(settings)
    if args.once:
        print(json.dumps({"published": platform.relay.drain()}))
        platform.close()
        return EXIT_OK
    # Block the signals before the relay thread starts (it inherits the mask), then wait for one.
    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM, signal.SIGINT})
    platform.relay.start(settings.outbox_poll_s)
    signal.sigwait({signal.SIGTERM, signal.SIGINT})
    platform.relay.stop()
    platform.close()
    return EXIT_OK


def cmd_demo(args: argparse.Namespace, settings: Settings) -> int:
    from llmobs.demo import run_demo
    from llmobs.platform import Platform

    paths = settings.paths
    items = load_dataset(paths.dataset)
    scenario = Scenario.load(paths.scenario)
    if args.collector:
        import httpx

        from llmobs.sdk.exporter import HttpTransport

        # Spans and alert evaluation go to a running collector; the platform here only supplies config.
        platform = Platform.build(Settings.from_env({}), shared=SharedConfig.load(paths))
        client = httpx.Client(
            base_url=args.collector, timeout=30, headers={"X-API-Key": args.api_key} if args.api_key else None
        )

        def remote_evaluate(at: Any) -> dict[str, Any]:
            from llmobs.util import iso

            response = client.post("/v1/alerts/evaluate", params={"at": iso(at)})
            response.raise_for_status()
            return response.json()

        summary = run_demo(
            platform, scenario, items, transport=HttpTransport(args.collector, args.api_key), evaluate_alerts=remote_evaluate
        )
    else:
        platform = Platform.build(settings)
        summary = run_demo(platform, scenario, items)
        from llmobs.aggregation import metrics_summary
        from llmobs.util import parse_iso

        # "Now" is the end of the simulated day, so newer spans in the store do not move the window.
        day_end = parse_iso(scenario.day) + timedelta(days=1)
        for group_by in ("route", "model"):
            groups = metrics_summary(platform.store, "1d", group_by, now=day_end)["groups"]
            summary[f"metrics_1d_by_{group_by}"] = groups
        summary["alerts"] = [a for a in _alerts(platform)]
    _write_json(args.out, summary)
    return EXIT_OK


def _alerts(platform: Any) -> list[dict[str, Any]]:
    from llmobs.alerts import alert_dict

    return [alert_dict(a) for a in platform.store.list_alerts()]


def cmd_evals_run(args: argparse.Namespace, settings: Settings) -> int:
    from llmobs.evaluators import EvaluatorSet
    from llmobs.judge import Judge, StandinJudge
    from llmobs.offline import report_markdown, run_offline
    from llmobs.sdk.redaction import Redactor

    paths = settings.paths
    dataset = Path(args.dataset) if args.dataset else paths.dataset
    shared = SharedConfig.load(paths)
    redactor = Redactor.from_config(paths.evaluators)
    # Offline runs always use the stand-in judge unless a real judge is configured explicitly.
    from llmobs.platform import build_judge

    judge = (
        build_judge(settings, shared, None)
        if settings.judge_provider != "standin"
        else Judge(StandinJudge(shared.evaluators.stopwords, shared.evaluators.refusal_phrases))
    )
    evaluators = EvaluatorSet(shared.evaluators, judge, redactor)
    transport = None
    if args.collector:
        from llmobs.sdk.exporter import HttpTransport

        transport = HttpTransport(args.collector, args.api_key)
    report = run_offline(
        args.variant,
        load_dataset(dataset),
        shared.variants,
        shared.prices,
        evaluators,
        redactor,
        dataset_name=dataset.name,
        transport=transport,
    )
    _write_json(args.out, report)
    if args.collector:
        import httpx

        headers = {"X-API-Key": args.api_key} if args.api_key else None
        httpx.post(args.collector.rstrip("/") + "/v1/offline/runs", json=report, headers=headers, timeout=30).raise_for_status()
    _step_summary(report_markdown(report))
    s = report["summary"]
    print(
        f"{report['run_id']}: {s['items_passed']}/{s['items']} items passed, pass rate {s['pass_rate']}, "
        f"cost {s['cost_usd']} USD, p95 {s['latency_ms']['p95']} ms",
        file=sys.stderr,
    )
    return EXIT_OK


def cmd_evals_gate(args: argparse.Namespace, settings: Settings) -> int:
    from llmobs.config import GateConfig
    from llmobs.offline import gate, gate_markdown

    try:
        baseline = json.loads(Path(args.baseline).read_text(encoding="utf-8"))
        candidate = json.loads(Path(args.candidate).read_text(encoding="utf-8"))
        verdict = gate(baseline, candidate, GateConfig.load(settings.paths.gate))
    except (OSError, ValueError, RecursionError) as exc:  # also not UTF-8, not JSON, GateInputError
        print(f"gate: bad input: {exc}", file=sys.stderr)
        return EXIT_USAGE
    _write_json(args.out, verdict)
    markdown = gate_markdown(verdict)
    _step_summary(markdown)
    print(markdown, file=sys.stderr)
    return EXIT_OK if verdict["passed"] else EXIT_GATE_FAILED


def cmd_alerts_evaluate(args: argparse.Namespace, settings: Settings) -> int:
    from llmobs.platform import Platform
    from llmobs.util import parse_iso

    try:
        at = parse_iso(args.at) if args.at else None
    except ValueError as exc:
        raise ConfigError(f"--at must be an ISO-8601 time: {exc}") from exc
    platform = Platform.build(settings)
    _write_json(None, platform.alerts.evaluate(at))
    return EXIT_OK


def cmd_sdk_fixture(args: argparse.Namespace, settings: Settings) -> int:
    """Span batch produced by this SDK, for the Java project's wire compatibility test."""
    from llmobs.fixtures import sdk_span_batch

    _write_json(args.out, sdk_span_batch(settings))
    return EXIT_OK


# ---------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="llmobs", description="LLM evaluation and observability toolkit")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("serve", help="run the collector and query API")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--demo", action="store_true", help="preload the demo day and the offline runs")
    p.set_defaults(func=cmd_serve)

    sub.add_parser("migrate", help="apply the SQL migrations to DATABASE_URL").set_defaults(func=cmd_migrate)
    p = sub.add_parser("topics", help="create the Kafka topics")
    p.add_argument("--check-only", action="store_true", help="create nothing, exit 3 when a topic is missing")
    p.set_defaults(func=cmd_topics)

    p = sub.add_parser("online-evals", help="Kafka consumer group <prefix>.online-evals")
    p.add_argument("--max-messages", type=int)
    p.add_argument("--idle-timeout", type=float, help="stop after this many idle seconds")
    p.set_defaults(func=cmd_online_evals)

    p = sub.add_parser("healthcheck", help="check the worker heartbeat file (probes)")
    p.add_argument("--max-age", type=float, default=60.0)
    p.set_defaults(func=cmd_healthcheck)
    p = sub.add_parser("relay", help="publish the outbox to Kafka")
    p.add_argument("--once", action="store_true")
    p.set_defaults(func=cmd_relay)

    p = sub.add_parser("demo", help="simulate the demo day and evaluate the alerts")
    p.add_argument("--collector", help="send spans to a running collector instead of an in-process one")
    p.add_argument("--api-key", default=os.environ.get("LLMOBS_API_KEY"))
    p.add_argument("--out", help="write the summary JSON here (default stdout)")
    p.set_defaults(func=cmd_demo)

    evals = sub.add_parser("evals", help="offline evaluation runs and the gate").add_subparsers(dest="evals", required=True)
    p = evals.add_parser("run", help="run the dataset against a stand-in variant")
    p.add_argument("--variant", required=True, choices=OFFLINE_VARIANTS)
    p.add_argument("--dataset")
    p.add_argument("--collector", help="also send the spans and the report to a running collector")
    p.add_argument("--api-key", default=os.environ.get("LLMOBS_API_KEY"))
    p.add_argument("--out")
    p.set_defaults(func=cmd_evals_run)
    p = evals.add_parser("gate", help="compare a candidate report with a baseline report")
    p.add_argument("--baseline", required=True)
    p.add_argument("--candidate", required=True)
    p.add_argument("--out")
    p.set_defaults(func=cmd_evals_gate)

    alerts = sub.add_parser("alerts", help="alert engine").add_subparsers(dest="alerts", required=True)
    p = alerts.add_parser("evaluate", help="evaluate every rule once")
    p.add_argument("--at", help="ISO time (default now)")
    p.set_defaults(func=cmd_alerts_evaluate)

    p = sub.add_parser("sdk-fixture", help="write a span batch produced by this SDK")
    p.add_argument("--out")
    p.set_defaults(func=cmd_sdk_fixture)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    logging_setup.configure()
    args = build_parser().parse_args(argv)
    try:
        settings = Settings.from_env()
        return int(args.func(args, settings))
    except Exception as exc:
        code = exit_code_for(exc)
        if code is None:
            raise
        if code == EXIT_USAGE:
            print(f"configuration error: {exc}", file=sys.stderr)
        else:
            log.error("a service is unreachable", extra={"error": f"{type(exc).__name__}: {exc}"})
        return code


def exit_code_for(exc: Exception) -> int | None:
    """2 for bad input or configuration, 3 for a service that cannot be used now, None for a bug."""
    import httpx
    from confluent_kafka import KafkaException

    from llmobs.judge import JudgeUnavailable
    from llmobs.store.migrate import MigrationError

    if isinstance(exc, httpx.HTTPStatusError):  # the collector answered: 401 or 400 is the caller's mistake
        status = exc.response.status_code
        return EXIT_USAGE if 400 <= status < 500 and status != 429 else EXIT_UNAVAILABLE
    if isinstance(exc, ConfigError | MigrationError | httpx.InvalidURL | httpx.UnsupportedProtocol):
        return EXIT_USAGE
    if isinstance(exc, psycopg.ProgrammingError) and exc.sqlstate is None:  # DATABASE_URL cannot be read
        return EXIT_USAGE
    if isinstance(exc, FileNotFoundError | FileExistsError | NotADirectoryError | IsADirectoryError | PermissionError):
        return EXIT_USAGE
    if isinstance(exc, OSError | psycopg.OperationalError | httpx.HTTPError | KafkaException | JudgeUnavailable):
        return EXIT_UNAVAILABLE
    return None
