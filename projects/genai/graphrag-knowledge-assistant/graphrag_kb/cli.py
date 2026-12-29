# Author: Animesh Kumar Dubey

"""Command line: python -m graphrag_kb {migrate, index, query, eval, worker, export-graph, stats}."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from dataclasses import asdict
from pathlib import Path

from .config import PROJECT_ROOT, Settings

DEFAULT_CORPUS = PROJECT_ROOT / "data" / "corpus"
DEFAULT_QUESTIONS = PROJECT_ROOT / "data" / "eval" / "questions.jsonl"


def _setup_logging(default: str = "WARNING") -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", default).upper(), format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )


def cmd_migrate(args: argparse.Namespace, settings: Settings) -> int:
    from .migrate import migrate

    if not settings.database_url:
        print("DATABASE_URL is not set; the in-memory store needs no migrations", file=sys.stderr)
        return 2
    applied = migrate(settings.database_url, settings.db_schema, settings.embedding_dim)
    print(f"applied {len(applied)} migration(s)" + "".join(f"\n  {m.version:03d}_{m.name}" for m in applied))
    return 0


def cmd_index(args: argparse.Namespace, settings: Settings) -> int:
    from .indexer import load_corpus
    from .runtime import build_runtime

    rt = build_runtime(settings)
    try:
        try:
            docs = load_corpus(Path(args.corpus))
        except (OSError, ValueError) as exc:
            print(f"cannot index: {exc}", file=sys.stderr)
            return 2
        run = rt.indexer.index(docs, full=args.full, prune=args.prune)
        for failure in run.failures:
            print(f"FAILED {failure}", file=sys.stderr)
        stats = rt.store.stats()
        if args.json:
            print(json.dumps({"run": asdict(run), "stats": stats}, indent=2))
        else:
            print(
                f"{run.mode} index: {run.docs_extracted} of {run.docs_seen} documents extracted, "
                + (f"{run.docs_deleted} deleted, " if run.docs_deleted else "")
                + f"{run.chunks_extracted} chunks ({run.chunks_skipped} skipped), "
                f"reports {run.reports_generated} generated / {run.reports_reused} reused, "
                f"extractor {run.extractor} ({run.prompt_version}), llm calls {run.llm_calls}, "
                f"tokens {run.prompt_tokens}+{run.completion_tokens}, cost {run.cost_usd:.4f} USD"
            )
            print(
                f"graph: {stats['entities']} entities, {stats['relations']} relations, {stats['claims']} claims, "
                f"{stats['communities']} communities, revision {stats['revision']} ({rt.store.backend})"
            )
        return 1 if run.failures else 0
    finally:
        rt.close()


def cmd_query(args: argparse.Namespace, settings: Settings) -> int:
    from .runtime import build_runtime

    rt = build_runtime(settings)
    try:
        result = rt.engine.query(args.question, args.mode)
        if args.json:
            print(json.dumps(result.to_dict(), indent=2))
            return 0
        print(result.answer)
        print()
        for c in result.citations:
            print(f"[{c.n}] {c.title} / {c.section or 'introduction'} ({c.chunk_id})")
        if result.entity_path:
            print("path: " + " -> ".join(e["name"] for e in result.entity_path))
        if result.communities:
            print("communities: " + ", ".join(result.communities))
        detail = f"mode {result.mode} ({result.routed_by}: {result.route_reason}), support {result.support:.3f}"
        if result.refused:
            detail += f", refused: {result.reason}"
        print(detail + f", {result.latency_ms:.1f} ms, generator {result.generator}")
        return 0
    finally:
        rt.close()


def cmd_eval(args: argparse.Namespace, settings: Settings) -> int:
    from .evaluation import check_gate, evaluate, load_questions, render_markdown
    from .indexer import load_corpus
    from .runtime import build_runtime

    rt = build_runtime(settings)
    try:
        if args.index_corpus:
            try:
                docs = load_corpus(Path(args.index_corpus))
            except (OSError, ValueError) as exc:
                print(f"cannot index: {exc}", file=sys.stderr)
                return 2
            rt.indexer.index(docs, prune=True)
        modes = tuple(args.modes.split(","))
        report = evaluate(rt.engine, load_questions(Path(args.questions)), modes)
        print(render_markdown(report))
        out = Path(args.out) if args.out else settings.eval_report_path
        if out:
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(report.to_dict(), indent=2) + "\n", encoding="utf-8")
        failures = check_gate(report, args.min_fact_recall, args.min_refusal_correctness)
        for failure in failures:
            print(f"GATE FAILED: {failure}", file=sys.stderr)
        if args.min_fact_recall is not None or args.min_refusal_correctness is not None:
            print("gate: " + ("failed" if failures else "passed"))
        return 1 if failures else 0
    finally:
        rt.close()


def cmd_worker(args: argparse.Namespace, settings: Settings) -> int:
    from .events.worker import run_worker

    return run_worker(settings, args.role, max_messages=args.max_messages, idle_timeout_s=args.idle_timeout)


def cmd_export(args: argparse.Namespace, settings: Settings) -> int:
    from .export import export_graphml, export_json
    from .store import open_store

    store = open_store(settings)
    try:
        text = export_graphml(store, args.level) if args.format == "graphml" else export_json(store, args.level)
    finally:
        store.close()
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text, encoding="utf-8")
        print(f"wrote {args.format} to {args.out}")
    else:
        sys.stdout.write(text)
    return 0


def cmd_stats(args: argparse.Namespace, settings: Settings) -> int:
    from .store import open_store

    store = open_store(settings)
    try:
        out = {
            "backend": store.backend,
            **store.stats(),
            "communities_by_level": {},
            "last_runs": [asdict(r) for r in store.runs(3)],
        }
        for c in store.communities():
            out["communities_by_level"][str(c.level)] = out["communities_by_level"].get(str(c.level), 0) + 1
        print(json.dumps(out, indent=2))
        return 0
    finally:
        store.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m graphrag_kb", description=__doc__)
    parser.add_argument("--snapshot", help="JSON snapshot of the in-memory store (overrides KG_SNAPSHOT)")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("migrate", help="apply pending SQL migrations to DATABASE_URL")

    p = sub.add_parser("index", help="index a folder of markdown documents")
    p.add_argument("--corpus", default=str(DEFAULT_CORPUS))
    p.add_argument("--full", action="store_true", help="re-extract every document, changed or not")
    p.add_argument("--prune", action="store_true", help="delete stored documents that are not in the folder")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("query", help="answer a question")
    p.add_argument("question")
    p.add_argument("--mode", default="auto", choices=["auto", "naive", "local", "global"])
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("eval", help="evaluate every mode on the labelled questions")
    p.add_argument("--questions", default=str(DEFAULT_QUESTIONS))
    p.add_argument("--modes", default="naive,local,global,auto")
    p.add_argument(
        "--out", help="write the full JSON report here (default: KG_EVAL_REPORT, which GET /evaluation serves)"
    )
    p.add_argument("--index-corpus", help="index this folder first (incremental, pruning other documents)")
    p.add_argument("--min-fact-recall", type=float, help="fail (exit 1) if auto mode's fact recall is lower")
    p.add_argument("--min-refusal-correctness", type=float, help="fail if auto mode's refusal correctness is lower")

    p = sub.add_parser("worker", help="run a Kafka consumer")
    p.add_argument("--role", choices=["extract", "communities"], default="extract")
    p.add_argument("--max-messages", type=int)
    p.add_argument("--idle-timeout", type=float, help="exit after this many idle seconds")

    p = sub.add_parser("export-graph", help="export the graph as GraphML or JSON")
    p.add_argument("--format", choices=["graphml", "json"], default="graphml")
    p.add_argument("--out")
    p.add_argument("--level", type=int, default=0, help="community level used to colour nodes")

    sub.add_parser("stats", help="store counts, communities per level and the last runs")
    return parser


COMMANDS = {
    "migrate": cmd_migrate,
    "index": cmd_index,
    "query": cmd_query,
    "eval": cmd_eval,
    "worker": cmd_worker,
    "export-graph": cmd_export,
    "stats": cmd_stats,
}


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    _setup_logging("INFO" if args.command == "worker" else "WARNING")
    env = dict(os.environ)
    if args.snapshot:
        env["KG_SNAPSHOT"] = args.snapshot
    settings = Settings.from_env(env)
    return COMMANDS[args.command](args, settings)
