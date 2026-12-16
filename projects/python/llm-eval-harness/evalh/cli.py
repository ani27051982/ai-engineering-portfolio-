"""Command line: python -m evalh run | compare | baseline | validate."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from . import gate, report
from .judge import make_judge
from .llm import LLMError, make_llm, resolve_provider
from .runner import run_suite
from .suite import SuiteError, load_suite
from .targets import BUILTIN, make_target

EXIT_OK, EXIT_GATE_FAILED, EXIT_USAGE = 0, 1, 2


def _add_run_options(p: argparse.ArgumentParser) -> None:
    p.add_argument("--target", help="demo, demo-regressed or an http(s) URL (default: the suite's target)")
    p.add_argument("--trials", type=int, help="trials per case (default: the suite's trials)")
    p.add_argument("--concurrency", type=int, default=4, help="trials run in parallel (default 4)")
    p.add_argument("--seed", type=int, default=7, help="base seed for per-trial seeds (default 7)")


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
    if target_name in BUILTIN:
        agent_llm = make_llm(resolve_provider(env), env)
        agent_label = agent_llm.label if agent_llm else f"stand-in support policy ({BUILTIN[target_name]}), not a model"
    else:
        agent_llm, agent_label = None, "external agent over HTTP"
    judge_llm = make_llm(resolve_provider(env, "JUDGE_PROVIDER") if env.get("JUDGE_PROVIDER")
                         else resolve_provider(env), env)
    target = make_target(target_name, agent_llm, float(env.get("EVAL_HTTP_TIMEOUT_S", "30")))
    return run_suite(suite, target, make_judge(judge_llm), trials=args.trials, concurrency=args.concurrency,
                     seed=args.seed, agent_llm=agent_label)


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
    if gate_result is None:
        return EXIT_OK
    print("\n" + gate.format_text(gate_result, args.baseline))
    return EXIT_OK if gate_result.passed else EXIT_GATE_FAILED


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


COMMANDS = {"run": cmd_run, "compare": cmd_compare, "baseline": cmd_baseline, "validate": cmd_validate}


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    env = os.environ if env is None else env
    try:
        return COMMANDS[args.command](args, env)
    except (SuiteError, LLMError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
