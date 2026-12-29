# Author: Animesh Kumar Dubey

"""Command line interface: python -m docqa
ingest|docs|search|ask|eval|migrate|topics|worker|analytics|analytics-report."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import textwrap
from dataclasses import replace
from pathlib import Path

from .config import Settings
from .embeddings import EmbeddingError
from .evaluation import evaluate, format_report, load_queries
from .llm import LLMError
from .retrieval import MODES, PG_MODES, Hit
from .service import DocQA
from .store import EmbedderMismatch


def _rank(hit: Hit, mode: str) -> str:
    keyword = ("fts", hit.fts) if mode in PG_MODES else ("bm25", hit.bm25)
    parts = []
    for name, value in (keyword, ("vector", hit.vector)):
        parts.append(f"{name} #{value.rank} ({value.score:.3f})" if value else f"{name} -")
    return "  ".join(parts)


def _cmd_ingest(qa: DocQA, args: argparse.Namespace) -> int:
    results = qa.ingest_paths([Path(p) for p in args.paths], recursive=args.recursive)
    if not results:
        print("no .pdf, .md or .txt files found", file=sys.stderr)
        return 1
    failed = 0
    for item in results:
        if item.error:
            failed += 1
            print(f"error    {item.path}: {item.error}")
            continue
        doc = item.result.document
        status = "added" if item.result.created else "skipped"  # same content already stored
        if item.result.replaced:
            status = "replaced"
        print(f"{status:<8} {item.path}  id={doc.id} pages={doc.pages} chunks={doc.chunks} "
              f"title={doc.title!r}")
    counts = qa.store.counts()
    print(f"store: {counts['documents']} documents, {counts['chunks']} chunks ({qa.embedder.name}, "
          f"{qa.store.kind})")
    return 1 if failed else 0


def _cmd_docs(qa: DocQA, args: argparse.Namespace) -> int:
    docs = qa.store.list_documents()
    if args.json:
        print(json.dumps([d.to_dict() for d in docs], indent=2))
        return 0
    for d in docs:
        print(f"{d.id}  {d.source:<28} pages={d.pages:<3} chunks={d.chunks:<3} {d.title}")
    return 0


def _cmd_search(qa: DocQA, args: argparse.Namespace) -> int:
    if args.mode not in qa.retriever.modes():
        print(f"mode {args.mode} needs PostgreSQL: set DATABASE_URL", file=sys.stderr)
        return 2
    hits = qa.search(args.query, args.mode, args.k)
    if args.json:
        print(json.dumps([h.to_dict() for h in hits], indent=2))
        return 0
    for i, hit in enumerate(hits, start=1):
        print(f"{i}. {hit.chunk.title}, page {hit.chunk.page}  score {hit.score:.4f}  "
              f"{_rank(hit, args.mode)}")
        snippet = " ".join(hit.chunk.text.split())
        print(textwrap.indent(textwrap.shorten(snippet, 160, placeholder=" ..."), "   "))
    return 0


def _cmd_ask(qa: DocQA, args: argparse.Namespace) -> int:
    result = qa.ask(args.question, args.k, args.mode)
    if args.json:
        print(json.dumps(result.to_dict(), indent=2))
        return 0
    print(textwrap.fill(result.answer, 100))
    if result.refused:
        print(f"\nrefused: {result.reason}")
    for c in result.citations:
        snippet = textwrap.shorten(c.snippet, 110, placeholder=" ...")
        print(f"[{c.n}] {c.title}, page {c.page}: {snippet}")
    for s in result.dropped:
        print(f"dropped sentence ({s.issue}): {s.text}")
    print(f"\nsupport {result.support:.3f} (MIN_SUPPORT {qa.settings.min_support:.2f}), "
          f"generator {result.generator}, mode {result.mode}")
    return 0


def _cmd_eval(qa: DocQA, args: argparse.Namespace) -> int:
    if qa.store.counts()["chunks"] == 0:
        print("the store is empty: run `make ingest-sample` first", file=sys.stderr)
        return 1
    report = evaluate(qa, load_queries(Path(args.queries)), args.k, ask_mode=args.ask_mode)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in report.items() if k != "details"}, indent=2)
          if args.json else format_report(report))
    return 0


def _cmd_migrate(_: DocQA | None, args: argparse.Namespace) -> int:
    from .migrate import applied_versions, migrate

    settings = _settings_from(args)
    if not settings.database_url:
        print("DATABASE_URL is not set (SQLite needs no migrations)", file=sys.stderr)
        return 2
    applied = migrate(settings.database_url, settings.db_schema)
    for m in applied:
        print(f"applied  {m.version:03d}_{m.name}")
    versions = applied_versions(settings.database_url, settings.db_schema)
    print(f"schema {settings.db_schema}: {len(versions)} migrations applied, "
          f"{len(applied)} new")
    return 0


def _cmd_analytics_report(_: DocQA | None, args: argparse.Namespace) -> int:
    from .pgstore import PgStore

    settings = _settings_from(args)
    if not settings.database_url:
        print("DATABASE_URL is not set: question events are stored only in Postgres",
              file=sys.stderr)
        return 2
    store = PgStore(settings.database_url, settings.db_schema, max_size=1,
                    auto_migrate=settings.db_auto_migrate)
    try:
        print(json.dumps(store.question_daily(args.days), indent=2))
    finally:
        store.close()
    return 0


def _install_stop_handlers(stop) -> None:
    """SIGINT and SIGTERM finish the current record, then shut down cleanly."""
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop())


def _kafka_settings(settings: Settings) -> Settings | None:
    if not settings.kafka_bootstrap_servers:
        print("KAFKA_BOOTSTRAP_SERVERS is not set", file=sys.stderr)
        return None
    return settings


def _cmd_topics(_: DocQA | None, args: argparse.Namespace) -> int:
    """Create the four topics (KAFKA_CREATE_TOPICS=true, the default) with
    KAFKA_REPLICATION_FACTOR replicas, or only check that they exist (false: the topics are
    managed elsewhere, as Terraform does on Event Hubs)."""
    from .events.kafka import ensure_topics, missing_topics, topic_specs

    settings = _kafka_settings(_settings_from(args))
    if settings is None:
        return 2
    specs = topic_specs(settings)
    if not settings.kafka_create_topics:
        missing = missing_topics(settings, specs, timeout_s=args.timeout)
        for spec in specs:
            state = "missing" if spec.name in missing else "exists"
            print(f"{state:<8} {spec.name} (not managed here)")
        return 1 if missing else 0
    created = ensure_topics(settings, specs, timeout_s=args.timeout)
    for spec in specs:
        state = "created" if spec.name in created else "exists"
        print(f"{state:<8} {spec.name} ({spec.partitions} partitions, "
              f"replication factor {settings.kafka_replication_factor})")
    return 0


def _cmd_worker(qa: DocQA, args: argparse.Namespace) -> int:
    from .events.kafka import make_consumer, make_producer
    from .events.worker import IngestWorker, WorkerStopped

    settings = _kafka_settings(qa.settings)
    if settings is None:
        return 2
    worker = IngestWorker(settings, qa,
                          make_consumer(settings, settings.ingest_group_id, "worker"),
                          make_producer(settings, "worker"),
                          heartbeat_file=settings.worker_heartbeat_file)
    _install_stop_handlers(worker.stop)
    try:
        stats = worker.run(max_messages=args.max_messages, idle_timeout_s=args.idle_timeout,
                           stats_interval_s=args.stats_interval)
    except WorkerStopped as exc:
        print(f"worker stopped: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(stats.to_dict()))
    return 0


def _cmd_analytics(_: DocQA | None, args: argparse.Namespace) -> int:
    from .events.analytics import AnalyticsConsumer
    from .events.kafka import make_consumer

    settings = _kafka_settings(_settings_from(args))
    if settings is None:
        return 2
    sink = None
    if settings.database_url:  # also keep every event in Postgres (question_events)
        from .pgstore import PgStore

        sink = PgStore(settings.database_url, settings.db_schema, max_size=2,
                       auto_migrate=settings.db_auto_migrate)
    consumer = AnalyticsConsumer(
        make_consumer(settings, settings.analytics_group_id, "analytics"),
        settings.topic_questions, settings.topic_ingested, out=sys.stdout,
        interval_s=args.interval, sink=sink)
    _install_stop_handlers(consumer.stop)
    try:
        consumer.run(max_messages=args.max_messages, idle_timeout_s=args.idle_timeout)
    finally:
        if sink is not None:
            sink.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m docqa", description=__doc__)
    parser.add_argument("--db", help="SQLite file (default: $DOCQA_DB or docqa.db); "
                                     "ignored when DATABASE_URL is set")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("ingest", help="add PDF, Markdown or text files (or folders)")
    p.add_argument("paths", nargs="+")
    p.add_argument("--recursive", action="store_true", help="descend into sub folders")
    p.set_defaults(func=_cmd_ingest)

    p = sub.add_parser("docs", help="list stored documents")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_docs)

    p = sub.add_parser("search", help="retrieve passages")
    p.add_argument("query")
    p.add_argument("--mode", choices=MODES, default="hybrid",
                   help="pg, pg-fts and pg-vector need DATABASE_URL")
    p.add_argument("--k", type=int, default=5)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_search)

    p = sub.add_parser("ask", help="answer a question with page citations")
    p.add_argument("question")
    p.add_argument("--k", type=int, default=None, help="passages given to the generator")
    p.add_argument("--mode", choices=MODES, default=None,
                   help="retrieval mode (default: ASK_MODE, pg with DATABASE_URL, else hybrid)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_ask)

    p = sub.add_parser("eval", help="retrieval and answer metrics on a labelled query set")
    p.add_argument("--queries", default="data/eval/queries.jsonl")
    p.add_argument("--k", type=int, default=None, help="passages given to the generator")
    p.add_argument("--out", help="also write the full report, with per query details, as JSON")
    p.add_argument("--ask-mode", choices=MODES, default=None,
                   help="retrieval mode for the answer metrics (default: ASK_MODE)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_eval)

    p = sub.add_parser("migrate", help="apply pending SQL migrations to DATABASE_URL")
    p.set_defaults(func=_cmd_migrate, needs_qa=False)

    p = sub.add_parser("topics", help="create the Kafka topics (or, with "
                                      "KAFKA_CREATE_TOPICS=false, check that they exist)")
    p.add_argument("--timeout", type=float, default=30.0, help="seconds per admin call")
    p.set_defaults(func=_cmd_topics, needs_qa=False)

    p = sub.add_parser("worker", help="Kafka mode: consume document.uploaded and ingest")
    p.add_argument("--max-messages", type=int, default=None, help="exit after N records")
    p.add_argument("--idle-timeout", type=float, default=None,
                   help="exit after this many seconds without a record")
    p.add_argument("--stats-interval", type=float, default=30.0,
                   help="seconds between stats log lines (counters and consumer lag)")
    p.set_defaults(func=_cmd_worker)

    p = sub.add_parser("analytics", help="aggregate question.answered events from Kafka")
    p.add_argument("--interval", type=float, default=30.0, help="seconds between summaries")
    p.add_argument("--max-messages", type=int, default=None)
    p.add_argument("--idle-timeout", type=float, default=None)
    p.set_defaults(func=_cmd_analytics, needs_qa=False)

    p = sub.add_parser("analytics-report",
                       help="daily question aggregates stored by the analytics consumer")
    p.add_argument("--days", type=int, default=30)
    p.set_defaults(func=_cmd_analytics_report, needs_qa=False)
    return parser


def _settings_from(args: argparse.Namespace) -> Settings:
    settings = Settings.from_env()
    if args.db:
        settings = replace(settings, db_path=Path(args.db))
    return settings


def main(argv: list[str] | None = None, qa: DocQA | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:  # bad connection settings (KAFKA_*, REDIS_*) stop here with the variable's name
        _settings_from(args)
    except ValueError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2
    if args.command in ("worker", "analytics"):
        logging.basicConfig(level=logging.INFO,
                            format="%(asctime)s %(levelname)s %(name)s %(message)s")
    owned = qa is None and getattr(args, "needs_qa", True)
    try:
        if owned:
            qa = DocQA(_settings_from(args))  # embeds, if the stored vectors are another model's
        return args.func(qa, args)
    except (LLMError, EmbeddingError, EmbedderMismatch) as exc:
        print(f"model error: {exc}", file=sys.stderr)
        return 1
    finally:
        if owned and qa is not None:
            qa.close()  # closes the Postgres pool
