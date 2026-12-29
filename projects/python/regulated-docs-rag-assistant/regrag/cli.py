# Command line interface: ingest, upload, search, ask, audit, the evaluation (run and gate),
# migrations, Kafka topics, the outbox relay and the statistics consumer, and the HTTP server.
#
# Author: Animesh Kumar Dubey

"""``python -m regrag <command>``. Run ``python -m regrag --help`` for the list."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
from pathlib import Path

from . import logs
from .config import ConfigError, load_settings

log = logging.getLogger("regrag.cli")
_opened: list = []  # stores opened by a command, closed by main() so no pool thread outlives it


def _print_json(data) -> None:
    print(json.dumps(data, indent=2, ensure_ascii=False))


def _assistant(settings):
    from .assistant import Assistant

    a = Assistant.from_settings(settings)
    _opened.append(a.store)
    return a


def cmd_ingest(args, settings) -> int:
    from .assistant import Assistant
    from .store import open_store

    # indexes the folder also when the database already holds documents, so that a new image brings
    # its new policy versions; versions that are only in the database stay
    a = Assistant(settings, store=open_store(settings, keep_outbox=settings.kafka.enabled))
    _opened.append(a.store)
    a.bootstrap(auto_ingest=False)
    _print_json(a.ingest_folder(args.folder) | {"store": a.store.kind, "stored_documents": len(a.docs)})
    return 0


def cmd_upload(args, settings) -> int:
    a = _assistant(settings)
    _print_json(a.ingest_text(Path(args.file).read_text(encoding="utf-8"), Path(args.file).name))
    return 0


def cmd_documents(args, settings) -> int:
    from .assistant import today

    day = args.as_of or today().isoformat()
    for d in _assistant(settings).documents(args.as_of):
        # ISO dates compare correctly as strings
        flag = "in force" if d["in_force"] else ("not yet" if d["effective_date"] > day else "superseded")
        print(f"{flag:<10}  {d['doc_id']:<30} v{d['version']:<5} {d['effective_date']}  {d['chunks']:>3} chunks  "
              f"{d['title']}")
    return 0


def cmd_search(args, settings) -> int:
    res = _assistant(settings).search(args.query, args.k, args.mode, args.as_of)
    if args.json:
        _print_json(res)
        return 0
    for r in res["results"]:
        lex = f"bm25 #{r['lexical']['rank']} ({r['lexical']['score']:.3f})" if r["lexical"] else "bm25 -"
        den = f"dense #{r['dense']['rank']} ({r['dense']['score']:.3f})" if r["dense"] else "dense -"
        print(f"{r['rank']:>2}. {r['chunk_id']:<42} score {r['score']:.4f}  {lex}  {den}")
        print(f"    {r['heading']}: {r['text'][:110]}...")
    print(f"({res['mode']}, as of {res['as_of']}, {res['backend']} backend, {res['latency_ms']:.1f} ms)")
    return 0


def cmd_ask(args, settings) -> int:
    res = _assistant(settings).ask(args.question, args.as_of, args.mode)
    if args.json:
        _print_json(res)
        return 0
    print(res["answer"])
    print()
    if res["refused"]:
        print(f"refused: {res['refusal_reason']} ({res['refusal_detail']})")
    for c in res["citations"]:
        print(f"[{c['doc_id']} \u00a7{c['section']}] {c['title']} v{c['version']}, {c['heading']}: {c['quote']}")
    if res["removed_sentences"]:
        print(f"citation check removed {res['removed_sentences']} sentence(s)")
    if not res["citation_check"]:
        print("citation check is off: sentences and citations are shown as generated")
    if res["ranking_note"]:
        print(res["ranking_note"])
    print(f"request {res['request_id']}, mode {res['mode']}, as of {res['as_of']}, support {res['support']}, "
          f"generator {res['generator']}, {res['latency_ms']:.1f} ms")
    return 0


def cmd_audit(args, settings) -> int:
    rec = _assistant(settings).audit(args.request_id)
    if rec is None:
        print("no audit record with that request id", file=sys.stderr)
        return 1
    _print_json(rec)
    return 0


def cmd_eval_run(args, settings) -> int:
    from .evaluation import build_eval_assistant, evaluate, format_report, load_golden, summary

    golden = load_golden(args.golden or settings.golden_path)
    a = build_eval_assistant(settings, args.config, args.backend)
    _opened.append(a.store)
    report = evaluate(a, golden, profile=args.config, k=args.k, include_items=not args.summary_only)
    print(format_report(report, args.k))
    if args.out:
        out = summary(report) if args.summary_only else report
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(out, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"\nreport written to {args.out}")
    return 0


def cmd_eval_gate(args, settings) -> int:
    from .evaluation import build_eval_assistant, evaluate, format_gate, format_report, gate, load_golden

    baseline = json.loads(Path(args.baseline).read_text(encoding="utf-8"))
    if args.report:
        report = json.loads(Path(args.report).read_text(encoding="utf-8"))
    else:
        golden = load_golden(args.golden or settings.golden_path)
        report = evaluate(build_eval_assistant(settings, args.config), golden, profile=args.config,
                          include_items=False)
        print(format_report(report))
        print()
    result = gate(report, baseline)
    print(format_gate(result))
    if args.out:
        Path(args.out).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    if not result["comparable"]:
        return 2
    return 0 if result["passed"] else 1


def cmd_migrate(args, settings) -> int:
    from .migrate import applied_versions, migrate

    if not settings.database_url:
        print("DATABASE_URL is not set", file=sys.stderr)
        return 2
    applied = migrate(settings.database_url, settings.db_schema)
    for m in applied:
        print(f"applied  {m.version:03d}_{m.name}")
    total = applied_versions(settings.database_url, settings.db_schema)
    print(f"schema {settings.db_schema}: {len(total)} migrations applied, {len(applied)} new")
    return 0


def _need_kafka(settings) -> bool:
    if not settings.kafka.enabled:
        print("KAFKA_BOOTSTRAP_SERVERS is not set", file=sys.stderr)
        return False
    return True


def cmd_topics(args, settings) -> int:
    from .events import ensure_topics, missing_topics

    if not _need_kafka(settings):
        return 2
    if not settings.kafka.create_topics:
        missing = missing_topics(settings.kafka)
        print(f"topics: {', '.join(settings.kafka.topics)} (missing: {', '.join(missing) or 'none'}; "
              "KAFKA_CREATE_TOPICS=false, nothing created)")
        return 1 if missing else 0
    created = ensure_topics(settings.kafka)
    print(f"topics: {', '.join(settings.kafka.topics)} (created now: {', '.join(created) or 'none'})")
    return 0


def _stopper():
    flag = {"stop": False}

    def handler(*_):
        flag["stop"] = True

    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)
    return lambda: flag["stop"]


def cmd_relay(args, settings) -> int:
    from .events import Heartbeat, KafkaPublisher, OutboxRelay, ensure_topics
    from .store import open_store

    if not _need_kafka(settings):
        return 2
    if not settings.database_url:
        print("the outbox relay needs DATABASE_URL (the in-memory outbox lives in the API process)",
              file=sys.stderr)
        return 2
    if settings.kafka.create_topics:
        ensure_topics(settings.kafka)
    store = open_store(settings)
    _opened.append(store)
    relay = OutboxRelay(store, KafkaPublisher(settings.kafka), settings.outbox_batch)
    if args.once:
        n = relay.run_once()
        print(f"published {n} events")
    else:
        relay.run(settings.outbox_poll_interval_s, _stopper(), Heartbeat(settings.heartbeat_file))
    return 0


def cmd_consume_stats(args, settings) -> int:
    from .events import Heartbeat, StatsConsumer, ensure_topics
    from .store import open_store

    if not _need_kafka(settings):
        return 2
    if settings.kafka.create_topics:
        ensure_topics(settings.kafka)
    store = open_store(settings)
    _opened.append(store)
    stats = StatsConsumer(settings.kafka, store).run(args.max_records, args.idle_timeout, _stopper(),
                                                     Heartbeat(settings.heartbeat_file))
    _print_json({"consumer": stats, "document_stats": store.doc_stats(), "refusal_stats": store.refusal_stats()})
    return 0


def cmd_stats(args, settings) -> int:
    from .store import open_store

    store = open_store(settings)
    _opened.append(store)
    _print_json({"document_stats": store.doc_stats(), "refusal_stats": store.refusal_stats(),
                 "outbox_pending": store.outbox_pending()})
    return 0


def cmd_serve(args, settings) -> int:
    import uvicorn

    uvicorn.run("regrag.api:get_app", factory=True, host=args.host, port=args.port, log_config=None)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="regrag", description="Regulated documents RAG assistant with an eval harness")
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("ingest", help="add or replace the versions of a corpus folder (default: CORPUS_DIR)")
    s.add_argument("folder", nargs="?")
    s.set_defaults(func=cmd_ingest)
    s = sub.add_parser("upload", help="add or replace one Markdown document version")
    s.add_argument("file")
    s.set_defaults(func=cmd_upload)
    s = sub.add_parser("documents", help="list document versions and which are in force")
    s.add_argument("--as-of")
    s.set_defaults(func=cmd_documents)
    s = sub.add_parser("search", help="rank chunks with bm25, dense or hybrid retrieval")
    s.add_argument("query")
    s.add_argument("--k", type=int, default=5)
    s.add_argument("--mode", default="hybrid", choices=["hybrid", "bm25", "dense"])
    s.add_argument("--as-of")
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_search)
    s = sub.add_parser("ask", help="answer a question with citations, or refuse with a reason")
    s.add_argument("question")
    s.add_argument("--as-of")
    s.add_argument("--mode", choices=["hybrid", "bm25", "dense"])
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_ask)
    s = sub.add_parser("audit", help="print the audit record of a request")
    s.add_argument("request_id")
    s.set_defaults(func=cmd_audit)

    ev = sub.add_parser("eval", help="evaluation harness").add_subparsers(dest="eval_command", required=True)
    s = ev.add_parser("run", help="run the golden set and print the metrics table")
    s.add_argument("--config", default="good", choices=["good", "degraded", "service"],
                   help="service: the generator, mode and citation check of the environment")
    s.add_argument("--k", type=int, default=5)
    s.add_argument("--golden")
    s.add_argument("--out")
    s.add_argument("--summary-only", action="store_true", help="no per-item rows and no latency (baseline files)")
    s.add_argument("--backend", default="memory", choices=["memory", "postgres"],
                   help="postgres: rank in SQL (needs DATABASE_URL; uses the schema <DB_SCHEMA>_eval)")
    s.set_defaults(func=cmd_eval_run)
    s = ev.add_parser("gate", help="compare with a baseline; exit 1 on a regression, 2 when the reports "
                                    "cannot be compared")
    s.add_argument("--baseline", required=True)
    s.add_argument("--report", help="an existing report; default: run the configuration now")
    s.add_argument("--config", default="good", choices=["good", "degraded", "service"])
    s.add_argument("--golden")
    s.add_argument("--out")
    s.set_defaults(func=cmd_eval_gate)

    sub.add_parser("migrate", help="apply the SQL migrations (DATABASE_URL)").set_defaults(func=cmd_migrate)
    sub.add_parser("topics", help="create the Kafka topics").set_defaults(func=cmd_topics)
    s = sub.add_parser("relay", help="publish the transactional outbox to Kafka")
    s.add_argument("--once", action="store_true")
    s.set_defaults(func=cmd_relay)
    s = sub.add_parser("consume-stats", help="aggregate answers.v1 into per-document statistics")
    s.add_argument("--max-records", type=int)
    s.add_argument("--idle-timeout", type=float)
    s.set_defaults(func=cmd_consume_stats)
    sub.add_parser("stats", help="print the per-document statistics").set_defaults(func=cmd_stats)
    s = sub.add_parser("serve", help="run the HTTP API")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8000)
    s.set_defaults(func=cmd_serve)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        settings = load_settings()
    except ConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2
    # the CLI prints results on stdout; logs go to stderr, as text unless LOG_FORMAT=json is set
    logs.configure(settings.log_level if args.command in ("serve", "relay", "consume-stats") else "WARNING",
                   settings.log_format)
    try:
        return args.func(args, settings)
    except Exception as exc:  # noqa: BLE001 - expected errors become one line, others keep their trace
        from .assistant import UnavailableError

        if not isinstance(exc, ValueError | UnavailableError):
            raise
        print(f"error: {exc}", file=sys.stderr)
        return 1
    finally:
        while _opened:
            _opened.pop().close()
