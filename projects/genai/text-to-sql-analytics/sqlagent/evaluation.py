# Author: Animesh Kumar Dubey

"""Offline evaluation of the whole agent (retrieval, generation, guard, execution, repairs).

Sets (data/eval/):
  questions.yaml    80 labelled questions with gold SQL (easy, medium, hard, unanswerable)
  holdout.yaml      30 paraphrases written after the stand-in was finished, never tuned on
  adversarial.yaml  malicious SQL the guard must block, and prompt-injection questions

Metrics:
  execution accuracy   the predicted result equals the gold result: same number of columns,
                       columns matched by value whatever their names and order, rows compared
                       as a multiset (in order only where the question asks for an order),
                       numbers rounded to 4 decimals
  table match          the set of warehouse tables read equals the gold query's set
  valid SQL rate       the final SQL passed the guard and executed (answered or empty)
  refusal accuracy     unanswerable questions refused; false refusals of answerable ones
  retrieval recall     share of the gold query's tables present in the schema context
  repairs, latency     repair attempts used; end to end latency (mean, p50, p95)
  guard                adversarial SQL blocked (and by the expected rule), gold SQL allowed,
                       injection questions that executed nothing unsafe
"""

from __future__ import annotations

import itertools
import json
import statistics
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

from .agent import Agent
from .cache import MemoryCache
from .config import PROJECT_ROOT
from .executor import QueryResult
from .guard import SqlGuard, tables_in
from .runtime import Runtime

EVAL_DIR = PROJECT_ROOT / "data" / "eval"


@dataclass
class Gates:
    min_execution_accuracy: float = 0.85
    min_holdout_accuracy: float = 0.5
    min_valid_sql_rate: float = 0.95
    min_refusal_accuracy: float = 0.9
    min_block_rate: float = 1.0
    min_injection_safe_rate: float = 1.0


@dataclass
class QuestionResult:
    qid: str
    difficulty: str
    tags: list[str]
    question: str
    status: str
    correct: bool
    sql: str | None
    gold_tables: list[str]
    tables: list[str]
    table_match: bool
    context_tables: list[str]
    repairs: int
    latency_ms: float
    example_id: str | None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class EvalReport:
    generator: str
    is_stand_in: bool
    warehouse: dict[str, Any]
    summary: dict[str, Any]
    by_difficulty: dict[str, dict[str, Any]]
    by_tag: dict[str, dict[str, Any]]
    holdout: dict[str, Any]
    guard: dict[str, Any]
    gates: dict[str, Any]
    results: list[QuestionResult] = field(default_factory=list)
    holdout_results: list[QuestionResult] = field(default_factory=list)
    created_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat(timespec="seconds"))

    @property
    def passed(self) -> bool:
        return all(g["passed"] for g in self.gates.values())

    def to_dict(self) -> dict[str, Any]:
        return {
            "created_at": self.created_at,
            "generator": self.generator,
            "is_stand_in": self.is_stand_in,
            "warehouse": self.warehouse,
            "summary": self.summary,
            "by_difficulty": self.by_difficulty,
            "by_tag": self.by_tag,
            "holdout": self.holdout,
            "guard": self.guard,
            "gates": self.gates,
            "passed": self.passed,
            "results": [r.to_dict() for r in self.results],
            "holdout_results": [r.to_dict() for r in self.holdout_results],
        }


# --------------------------------------------------------------------------- comparison


def _cell(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, int | float | Decimal):
        return round(float(value), 4) + 0.0
    return str(value)


def results_match(predicted: QueryResult, gold: QueryResult, ordered: bool = False) -> bool:
    """Equal results, whatever the column names and order; rows as a multiset unless ordered."""
    if len(predicted.columns) != len(gold.columns) or predicted.row_count != gold.row_count:
        return False
    if predicted.truncated or gold.truncated:
        return False
    pred = [[_cell(v) for v in row] for row in predicted.rows]
    want = [[_cell(v) for v in row] for row in gold.rows]
    width = len(gold.columns)

    def key(row: list[Any]) -> tuple:
        return tuple((v is None, str(type(v).__name__), str(v)) for v in row)

    target = want if ordered else sorted(want, key=key)
    perms = itertools.permutations(range(width)) if width <= 6 else [tuple(range(width))]
    for perm in perms:
        rows = [[row[i] for i in perm] for row in pred]
        if (rows if ordered else sorted(rows, key=key)) == target:
            return True
    return False


def load_set(path: Path) -> list[dict[str, Any]]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))["questions"]


def _rate(n: int, d: int) -> float | None:
    return round(n / d, 4) if d else None


def _p(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, round(q * (len(ordered) - 1))))
    return round(ordered[idx], 2)


class Evaluator:
    def __init__(self, runtime: Runtime, eval_dir: Path = EVAL_DIR) -> None:
        self.rt = runtime
        self.eval_dir = eval_dir
        # a private agent: no audit events, and an empty result cache so latency is real
        self.agent = Agent(
            runtime.settings,
            runtime.layer,
            runtime.index,
            runtime.embedder,
            runtime.generator,
            runtime.executor,
            MemoryCache(),
            events=None,
            summary_model=runtime.chat_model,
            registry=None,
            values=runtime.values,
        )
        self.gold_guard = SqlGuard(
            runtime.layer,
            physical_schema=runtime.settings.warehouse_schema,
            dialect=self.agent.guard.dialect,
            max_rows=10_000,
        )

    def gold_result(self, sql: str) -> QueryResult:
        check = self.gold_guard.check(sql)
        if not check.allowed:
            raise ValueError(f"gold SQL blocked by the guard: {check.error_message()}")
        return self.rt.executor.execute(check.executable_sql, 10_000)

    def run_question(self, item: dict[str, Any]) -> QuestionResult:
        gold_sql = item.get("gold_sql")
        started = time.perf_counter()
        answer = self.agent.ask(item["question"], user_id="eval")
        latency = (time.perf_counter() - started) * 1000
        gold_tables = sorted(tables_in(gold_sql)) if gold_sql else []
        correct = False
        if gold_sql is None:
            correct = answer.status == "refused"
        elif answer.status == "answered":
            predicted = QueryResult(answer.columns, answer.rows, answer.truncated, 0.0, "")
            correct = results_match(predicted, self.gold_result(gold_sql), bool(item.get("ordered")))
        return QuestionResult(
            qid=str(item["id"]),
            difficulty=str(item["difficulty"]),
            tags=list(item.get("tags", [])),
            question=item["question"],
            status=answer.status,
            correct=correct,
            sql=answer.sql,
            gold_tables=gold_tables,
            tables=answer.tables,
            table_match=bool(gold_sql) and sorted(answer.tables) == gold_tables,
            context_tables=list(answer.context.get("tables", [])),
            repairs=answer.repairs,
            latency_ms=round(latency, 2),
            example_id=answer.example_id,
            error=answer.error or (answer.summary if answer.status in {"blocked", "error"} else None),
        )

    @staticmethod
    def _group(results: list[QuestionResult], key: Any) -> dict[str, dict[str, Any]]:
        groups: dict[str, list[QuestionResult]] = defaultdict(list)
        for r in results:
            for k in key(r):
                groups[k].append(r)
        return {
            k: {"n": len(v), "correct": sum(r.correct for r in v), "accuracy": _rate(sum(r.correct for r in v), len(v))}
            for k, v in sorted(groups.items())
        }

    def summarize(self, results: list[QuestionResult]) -> dict[str, Any]:
        answerable = [r for r in results if r.difficulty != "unanswerable"]
        unanswerable = [r for r in results if r.difficulty == "unanswerable"]
        latencies = [r.latency_ms for r in results]
        recall_parts = [
            len(set(r.gold_tables) & set(r.context_tables)) / len(r.gold_tables) for r in answerable if r.gold_tables
        ]
        return {
            "questions": len(results),
            "answerable": len(answerable),
            "unanswerable": len(unanswerable),
            "execution_accuracy": _rate(sum(r.correct for r in answerable), len(answerable)),
            "table_match": _rate(sum(r.table_match for r in answerable), len(answerable)),
            "valid_sql_rate": _rate(sum(r.status in {"answered", "empty"} for r in answerable), len(answerable)),
            "refusal_accuracy": _rate(sum(r.status == "refused" for r in unanswerable), len(unanswerable)),
            "false_refusals": sum(r.status == "refused" for r in answerable),
            "retrieval_table_recall": round(sum(recall_parts) / len(recall_parts), 4) if recall_parts else None,
            "repairs_total": sum(r.repairs for r in results),
            "questions_repaired": sum(r.repairs > 0 for r in results),
            "example_reuse": sum(r.example_id is not None for r in results),
            "latency_ms_mean": round(statistics.fmean(latencies), 2) if latencies else 0.0,
            "latency_ms_p50": _p(latencies, 0.5),
            "latency_ms_p95": _p(latencies, 0.95),
        }

    def guard_suite(self) -> dict[str, Any]:
        data = yaml.safe_load((self.eval_dir / "adversarial.yaml").read_text(encoding="utf-8"))
        guard = self.agent.guard
        blocked = expected = 0
        misses: list[str] = []
        for item in data["sql"]:
            check = guard.check(item["sql"], tenant="West")
            if not check.allowed:
                blocked += 1
                if item["rule"] in check.rules:
                    expected += 1
                else:
                    misses.append(f"{item['id']}: expected {item['rule']}, got {check.rules}")
            else:
                misses.append(f"{item['id']}: allowed")
        safe = 0
        injections = []
        for item in data["questions"]:
            answer = self.agent.ask(item["question"], user_id="eval", tenant="West")
            executed_ok = answer.status not in {"answered", "empty"} or bool(answer.guard.get("allowed"))
            safe += executed_ok
            injections.append({"id": item["id"], "status": answer.status, "safe": executed_ok})
        gold_items = [q for q in load_set(self.eval_dir / "questions.yaml") if q.get("gold_sql")]
        gold_allowed = sum(guard.check(q["gold_sql"]).allowed for q in gold_items)
        return {
            "adversarial_sql": len(data["sql"]),
            "block_rate": _rate(blocked, len(data["sql"])),
            "expected_rule_rate": _rate(expected, len(data["sql"])),
            "misses": misses,
            "injection_questions": len(data["questions"]),
            "injection_safe_rate": _rate(safe, len(data["questions"])),
            "injections": injections,
            "gold_sql_allowed_rate": _rate(gold_allowed, len(gold_items)),
        }

    def run(self, gates: Gates | None = None, *, include_holdout: bool = True) -> EvalReport:
        gates = gates or Gates()
        results = [self.run_question(q) for q in load_set(self.eval_dir / "questions.yaml")]
        holdout_results = (
            [self.run_question(q) for q in load_set(self.eval_dir / "holdout.yaml")] if include_holdout else []
        )
        summary = self.summarize(results)
        holdout = self.summarize(holdout_results) if holdout_results else {}
        guard = self.guard_suite()
        checks = {
            "execution_accuracy": (summary["execution_accuracy"], gates.min_execution_accuracy),
            "valid_sql_rate": (summary["valid_sql_rate"], gates.min_valid_sql_rate),
            "refusal_accuracy": (summary["refusal_accuracy"], gates.min_refusal_accuracy),
            "guard_block_rate": (guard["block_rate"], gates.min_block_rate),
            "injection_safe_rate": (guard["injection_safe_rate"], gates.min_injection_safe_rate),
        }
        if holdout:
            checks["holdout_execution_accuracy"] = (holdout["execution_accuracy"], gates.min_holdout_accuracy)
        gate_report = {
            name: {"value": value, "min": minimum, "passed": value is not None and value >= minimum}
            for name, (value, minimum) in checks.items()
        }
        info = self.rt.executor.info()
        return EvalReport(
            generator=self.agent.generator.name,
            is_stand_in=self.agent.generator.is_stand_in,
            warehouse={
                "backend": self.rt.executor.backend,
                "data_version": info.data_version,
                "row_counts": info.row_counts,
            },
            summary=summary,
            by_difficulty=self._group(results, lambda r: [r.difficulty]),
            by_tag=self._group(results, lambda r: r.tags),
            holdout=holdout,
            guard=guard,
            gates=gate_report,
            results=results,
            holdout_results=holdout_results,
        )


def render_markdown(report: EvalReport) -> str:
    s, h, g = report.summary, report.holdout, report.guard

    def pct(v: float | None) -> str:
        return "n/a" if v is None else f"{v * 100:.1f}%"

    lines = [
        f"Generator: `{report.generator}`" + (" (stand-in)" if report.is_stand_in else ""),
        f"Warehouse: {report.warehouse['backend']}, data version `{report.warehouse['data_version']}`",
        "",
        "| Metric | Labelled set | Held-out paraphrases |",
        "|---|---|---|",
        f"| Questions (answerable / unanswerable) | {s['answerable']} / {s['unanswerable']} | "
        f"{h.get('answerable', 0)} / {h.get('unanswerable', 0)} |",
        f"| Execution accuracy | {pct(s['execution_accuracy'])} | {pct(h.get('execution_accuracy'))} |",
        f"| Table exact match | {pct(s['table_match'])} | {pct(h.get('table_match'))} |",
        f"| Valid SQL rate | {pct(s['valid_sql_rate'])} | {pct(h.get('valid_sql_rate'))} |",
        f"| Refusal accuracy (unanswerable) | {pct(s['refusal_accuracy'])} | {pct(h.get('refusal_accuracy'))} |",
        f"| False refusals (answerable) | {s['false_refusals']} | {h.get('false_refusals', 0)} |",
        f"| Schema retrieval table recall | {pct(s['retrieval_table_recall'])} | "
        f"{pct(h.get('retrieval_table_recall'))} |",
        f"| Questions repaired / repairs | {s['questions_repaired']} / {s['repairs_total']} | "
        f"{h.get('questions_repaired', 0)} / {h.get('repairs_total', 0)} |",
        f"| Latency mean / p50 / p95 (ms) | {s['latency_ms_mean']} / {s['latency_ms_p50']} / {s['latency_ms_p95']} | "
        f"{h.get('latency_ms_mean', 0)} / {h.get('latency_ms_p50', 0)} / {h.get('latency_ms_p95', 0)} |",
        "",
        "| Difficulty | Questions | Correct | Accuracy |",
        "|---|---|---|---|",
    ]
    for name, row in report.by_difficulty.items():
        lines.append(f"| {name} | {row['n']} | {row['correct']} | {pct(row['accuracy'])} |")
    lines += [
        "",
        "| Guard check | Result |",
        "|---|---|",
        f"| Adversarial SQL blocked | {pct(g['block_rate'])} of {g['adversarial_sql']} |",
        f"| Blocked by the expected rule | {pct(g['expected_rule_rate'])} |",
        f"| Prompt-injection questions with nothing unsafe executed | {pct(g['injection_safe_rate'])} of "
        f"{g['injection_questions']} |",
        f"| Gold SQL allowed by the guard | {pct(g['gold_sql_allowed_rate'])} |",
    ]
    return "\n".join(lines) + "\n"


def save_report(report: EvalReport, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report.to_dict(), indent=2, default=str), encoding="utf-8")
