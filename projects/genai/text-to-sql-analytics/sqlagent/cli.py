# Author: Animesh Kumar Dubey

"""Command line: python -m sqlagent {migrate, load-warehouse, index-schema, ask, eval, worker,
review, topics, serve}."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path

from .config import Settings
from .warehouse.reader import ReaderError


def _setup_logging(default: str = "WARNING") -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", default).upper(), format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    logging.getLogger("sqlglot").setLevel(logging.ERROR)


def cmd_migrate(args: argparse.Namespace, settings: Settings) -> int:
    from .migrate import migrate

    if not settings.database_url:
        print("DATABASE_URL is not set; the in-memory store needs no migrations", file=sys.stderr)
        return 2
    applied = migrate(settings.database_url, settings.db_schema, settings.embedding_dim)
    print(f"applied {len(applied)} migration(s)" + "".join(f"\n  {m.version:03d}_{m.name}" for m in applied))
    if settings.warehouse_backend == "postgres":
        from .warehouse.reader import ensure_reader_login, reader_conninfo

        try:
            reader = reader_conninfo(settings.database_url, settings.reader_role, settings.warehouse_database_url)
            ensure_reader_login(settings.database_url, reader)
        except ReaderError as exc:  # the schema is migrated; whoever queries the warehouse needs the login
            print(f"warning: {exc}", file=sys.stderr)
    return 0


def cmd_load_warehouse(args: argparse.Namespace, settings: Settings) -> int:
    from .warehouse.generator import generate
    from .warehouse.loader import load_duckdb, load_postgres

    backend = args.backend or settings.warehouse_backend
    wh = generate(seed=args.seed, scale=args.scale)
    if backend == "postgres":
        if not settings.database_url:
            print("load-warehouse --backend postgres needs DATABASE_URL", file=sys.stderr)
            return 2
        counts = load_postgres(
            wh,
            settings.database_url,
            settings.warehouse_schema,
            settings.reader_role,
            settings.db_schema,
            settings.warehouse_database_url,
        )
        where = f"postgres schema {settings.warehouse_schema} (read by its own login)"
    else:
        path = Path(args.path or settings.warehouse_path)
        counts = load_duckdb(wh, path, settings.warehouse_schema)
        where = f"duckdb file {path}"
    print(f"loaded {sum(counts.values())} rows into {where}, data version {wh.data_version}")
    print("  " + ", ".join(f"{t} {n}" for t, n in counts.items()))
    return 0


def cmd_index_schema(args: argparse.Namespace, settings: Settings) -> int:
    from .runtime import Runtime

    rt = Runtime.build(settings, auto_index=False)
    try:
        counts = rt.index_schema()
        print(
            f"indexed {sum(counts.values())} schema documents ({rt.index.backend}, {rt.index.embedder}): "
            + ", ".join(f"{k} {v}" for k, v in sorted(counts.items()))
        )
        return 0
    finally:
        rt.close()


def cmd_ask(args: argparse.Namespace, settings: Settings) -> int:
    from .runtime import Runtime

    rt = Runtime.build(settings)
    try:
        result = rt.agent.ask(" ".join(args.question), user_id=args.user, tenant=args.tenant)
        if args.json:
            print(json.dumps(result.to_dict(), indent=2, default=str))
            return 0 if result.status in {"answered", "refused", "empty"} else 1
        label = " (stand-in)" if result.is_stand_in else ""
        print(f"status: {result.status}   generator: {result.generator}{label}   repairs: {result.repairs}")
        if result.sql:
            print("\nSQL:\n" + result.sql)
        if result.columns:
            print("\n" + " | ".join(result.columns))
            for row in result.rows[: args.rows]:
                print(" | ".join("" if v is None else str(v) for v in row))
            if result.row_count > args.rows:
                print(f"... {result.row_count - args.rows} more rows")
        print("\n" + result.summary)
        for a in result.assumptions:
            print(f"  assumption: {a}")
        for d in result.definitions:
            print(f"  definition: {d['label']}: {d['description']}")
        if result.chart.get("kind"):
            print(f"  chart: {result.chart['kind']}")
        print(f"  {result.timings_ms.get('total', 0):.1f} ms, data version {result.data_version}")
        return 0 if result.status in {"answered", "refused", "empty"} else 1
    finally:
        rt.close()


def cmd_eval(args: argparse.Namespace, settings: Settings) -> int:
    from .evaluation import Evaluator, Gates, render_markdown, save_report
    from .runtime import Runtime

    rt = Runtime.build(settings)
    try:
        gates = Gates(
            min_execution_accuracy=args.min_ex,
            min_holdout_accuracy=args.min_holdout,
            min_valid_sql_rate=args.min_valid,
            min_refusal_accuracy=args.min_refusal,
            min_block_rate=args.min_block,
            min_injection_safe_rate=args.min_injection,
        )
        report = Evaluator(rt).run(gates, include_holdout=not args.no_holdout)
        out = Path(args.output or settings.eval_report_path)
        save_report(report, out)
        if settings.database_url and not args.no_store:
            rt.store.save_eval_run(report.generator, report.summary, report.to_dict())
        print(render_markdown(report))
        if args.show_failures:
            for r in report.results + report.holdout_results:
                if not r.correct:
                    print(f"FAIL {r.qid} [{r.status}] {r.question}")
        for name, gate in report.gates.items():
            mark = "ok  " if gate["passed"] else "FAIL"
            print(f"gate {mark} {name}: {gate['value']} (min {gate['min']})")
        print(f"report written to {out}")
        return 0 if report.passed or not args.gate else 1
    finally:
        rt.close()


def cmd_topics(args: argparse.Namespace, settings: Settings) -> int:
    from .events.kafka import ensure_topics

    if not settings.kafka_bootstrap_servers:
        print("KAFKA_BOOTSTRAP_SERVERS is not set", file=sys.stderr)
        return 2
    created = ensure_topics(settings, replication=settings.kafka_replication_factor)
    print("created: " + (", ".join(created) if created else "nothing (all topics exist)"))
    return 0


def cmd_worker(args: argparse.Namespace, settings: Settings) -> int:
    from .events.kafka import ensure_topics, make_consumer, make_producer
    from .events.publisher import EventPublisher
    from .events.worker import audit_worker, feedback_worker
    from .guard import SqlGuard
    from .runtime import open_store
    from .semantic import load_semantic_layer

    if not settings.kafka_bootstrap_servers:
        print("the workers need KAFKA_BOOTSTRAP_SERVERS", file=sys.stderr)
        return 2
    if settings.kafka_create_topics:
        ensure_topics(settings, replication=settings.kafka_replication_factor)
    store = open_store(settings)
    publisher = EventPublisher(
        make_producer(settings, f"{args.role}-worker"), f"{args.role}-worker", settings.kafka_publish_timeout_s
    )
    if args.role == "audit":
        consumer = make_consumer(settings, settings.audit_group, "audit-worker")
        worker = audit_worker(consumer, publisher, settings, store)
    else:
        layer = load_semantic_layer()
        guard = SqlGuard(layer, physical_schema=settings.warehouse_schema, max_rows=settings.max_rows)
        consumer = make_consumer(settings, settings.feedback_group, "feedback-worker")
        worker = feedback_worker(consumer, publisher, settings, store, guard)
    logging.getLogger(__name__).info("%s worker started on %s", args.role, worker.topic)
    stats = worker.run(max_idle_s=args.max_idle)
    print(json.dumps(stats.__dict__))
    store.close()
    return 0


def cmd_review(args: argparse.Namespace, settings: Settings) -> int:
    from .runtime import Runtime

    rt = Runtime.build(settings)
    try:
        if args.action == "list":
            rows = rt.store.candidates(None if args.status == "all" else args.status)
            for c in rows:
                print(
                    f"#{c.candidate_id} [{c.status}] ({c.source}) {c.question}\n    {' '.join(c.sql.split())}\n"
                    f"    {c.validation}"
                )
            print(f"{len(rows)} candidate(s)")
            return 0
        if args.id is None:
            print("approve and reject need --id", file=sys.stderr)
            return 2
        candidate = rt.review(args.id, args.action == "approve", args.reviewer)
        print(
            f"candidate #{candidate.candidate_id} {candidate.status}"
            + (" and indexed as a verified example" if candidate.status == "approved" else "")
        )
        return 0
    finally:
        rt.close()


def cmd_serve(args: argparse.Namespace, settings: Settings) -> int:
    import uvicorn

    uvicorn.run("sqlagent.api:app_from_env", factory=True, host=args.host, port=args.port, log_level="info")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m sqlagent", description="Text-to-SQL analytics agent")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("migrate", help="apply the application migrations (needs DATABASE_URL)").set_defaults(
        func=cmd_migrate
    )

    p = sub.add_parser("load-warehouse", help="generate the synthetic retail warehouse and load it")
    p.add_argument("--backend", choices=["duckdb", "postgres"], default=None)
    p.add_argument("--scale", type=float, default=1.0, help="1.0 is about 27,000 orders; 0.1 for a quick run")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--path", default=None, help="DuckDB file (default WAREHOUSE_PATH)")
    p.set_defaults(func=cmd_load_warehouse)

    sub.add_parser("index-schema", help="(re)build the schema RAG index").set_defaults(func=cmd_index_schema)

    p = sub.add_parser("ask", help="answer one question")
    p.add_argument("question", nargs="+")
    p.add_argument("--user", default="cli")
    p.add_argument("--tenant", default=None, help="store region to scope rows to")
    p.add_argument("--rows", type=int, default=15)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_ask)

    p = sub.add_parser("eval", help="run the evaluation sets and print the metrics")
    p.add_argument("--output", default=None)
    p.add_argument("--gate", action="store_true", help="exit 1 when a gate fails")
    p.add_argument("--min-ex", type=float, default=0.85)
    p.add_argument("--min-holdout", type=float, default=0.5)
    p.add_argument("--min-valid", type=float, default=0.95)
    p.add_argument("--min-refusal", type=float, default=0.9)
    p.add_argument("--min-block", type=float, default=1.0)
    p.add_argument("--min-injection", type=float, default=1.0)
    p.add_argument("--no-holdout", action="store_true")
    p.add_argument("--no-store", action="store_true", help="do not save the run in eval_runs")
    p.add_argument("--show-failures", action="store_true")
    p.set_defaults(func=cmd_eval)

    sub.add_parser("topics", help="create the Kafka topics").set_defaults(func=cmd_topics)

    p = sub.add_parser("worker", help="run a Kafka consumer")
    p.add_argument("--role", choices=["audit", "feedback"], required=True)
    p.add_argument("--max-idle", type=float, default=None, help="stop after this many idle seconds")
    p.set_defaults(func=cmd_worker)

    p = sub.add_parser("review", help="review example candidates proposed by feedback")
    p.add_argument("action", choices=["list", "approve", "reject"])
    p.add_argument("--id", type=int, default=None)
    p.add_argument("--status", default="pending", choices=["pending", "approved", "rejected", "all"])
    p.add_argument("--reviewer", default=os.environ.get("USER", "reviewer"))
    p.set_defaults(func=cmd_review)

    p = sub.add_parser("serve", help="run the API with uvicorn")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    p.set_defaults(func=cmd_serve)
    return parser


def main(argv: list[str] | None = None) -> int:
    _setup_logging()
    args = build_parser().parse_args(argv)
    settings = Settings.from_env()
    try:
        return int(args.func(args, settings) or 0)
    except ReaderError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
