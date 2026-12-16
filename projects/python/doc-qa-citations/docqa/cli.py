"""Command line interface: python -m docqa ingest|docs|search|ask|eval."""

from __future__ import annotations

import argparse
import json
import sys
import textwrap
from dataclasses import replace
from pathlib import Path

from .config import Settings
from .evaluation import evaluate, format_report, load_queries
from .retrieval import MODES, Hit
from .service import DocQA


def _rank(hit: Hit) -> str:
    parts = []
    for name, value in (("bm25", hit.bm25), ("vector", hit.vector)):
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
    print(f"store: {counts['documents']} documents, {counts['chunks']} chunks ({qa.embedder.name})")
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
    hits = qa.search(args.query, args.mode, args.k)
    if args.json:
        print(json.dumps([h.to_dict() for h in hits], indent=2))
        return 0
    for i, hit in enumerate(hits, start=1):
        print(f"{i}. {hit.chunk.title}, page {hit.chunk.page}  score {hit.score:.4f}  {_rank(hit)}")
        snippet = " ".join(hit.chunk.text.split())
        print(textwrap.indent(textwrap.shorten(snippet, 160, placeholder=" ..."), "   "))
    return 0


def _cmd_ask(qa: DocQA, args: argparse.Namespace) -> int:
    result = qa.ask(args.question, args.k)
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
          f"generator {result.generator}")
    return 0


def _cmd_eval(qa: DocQA, args: argparse.Namespace) -> int:
    if qa.store.counts()["chunks"] == 0:
        print("the store is empty: run `make ingest-sample` first", file=sys.stderr)
        return 1
    report = evaluate(qa, load_queries(Path(args.queries)), args.k)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in report.items() if k != "details"}, indent=2)
          if args.json else format_report(report))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m docqa", description=__doc__)
    parser.add_argument("--db", help="SQLite file (default: $DOCQA_DB or docqa.db)")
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
    p.add_argument("--mode", choices=MODES, default="hybrid")
    p.add_argument("--k", type=int, default=5)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_search)

    p = sub.add_parser("ask", help="answer a question with page citations")
    p.add_argument("question")
    p.add_argument("--k", type=int, default=None, help="passages given to the generator")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_ask)

    p = sub.add_parser("eval", help="retrieval and answer metrics on a labelled query set")
    p.add_argument("--queries", default="data/eval/queries.jsonl")
    p.add_argument("--k", type=int, default=None, help="passages given to the generator")
    p.add_argument("--out", help="also write the full report, with per query details, as JSON")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_eval)
    return parser


def main(argv: list[str] | None = None, qa: DocQA | None = None) -> int:
    args = build_parser().parse_args(argv)
    if qa is None:
        settings = Settings.from_env()
        if args.db:
            settings = replace(settings, db_path=Path(args.db))
        qa = DocQA(settings)
    return args.func(qa, args)
