# Author: Animesh Kumar Dubey

"""Evaluation of every search mode on the labelled question set.

Per mode and question type:

* fact recall: share of a question's gold facts found in the answer (normalised
  substring match), averaged over answerable questions;
* retrieval recall: share of a question's gold facts that stand in the chunks the mode
  retrieved, whatever the generator then wrote: it tells a search that missed the fact from a
  generator that left it out;
* evidence recall: share of a question's supporting documents that the answer cites;
* citation validity: share of citations whose chunk contains at least half of the
  terms of the sentences that cite it (the citation check already drops citations
  to sources that were not retrieved; this checks the cited text supports the sentence);
* refusal correctness: answerable questions answered and unanswerable ones refused;
* prompt tokens (estimated with the project's tokenizer: what the generation prompts
  would send to a model, including every map prompt in global search) and latency.
"""

from __future__ import annotations

import json
import statistics
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .query import QueryEngine, QueryResult
from .text import contains_fact

MODES = ("naive", "local", "global", "auto")
TYPES = ("single_hop", "multi_hop", "global", "unanswerable")


@dataclass
class Question:
    id: str
    type: str
    question: str
    gold_facts: list[str]
    supporting_docs: list[str]
    answerable: bool = True


@dataclass
class QuestionScore:
    id: str
    type: str
    mode: str
    routed_to: str
    refused: bool
    refusal_correct: bool
    fact_recall: float | None
    retrieval_recall: float | None
    evidence_recall: float | None
    citations: int
    grounded_citations: int
    prompt_tokens: int
    latency_ms: float
    answer: str
    reason: str | None


@dataclass
class Aggregate:
    questions: int = 0
    fact_recall: float | None = None
    retrieval_recall: float | None = None
    evidence_recall: float | None = None
    citation_validity: float | None = None
    refusal_correctness: float | None = None
    mean_prompt_tokens: float = 0.0
    mean_latency_ms: float = 0.0
    p95_latency_ms: float = 0.0


@dataclass
class EvalReport:
    generator: str
    store: str
    graph: dict[str, int]
    overall: dict[str, Aggregate] = field(default_factory=dict)
    by_type: dict[str, dict[str, Aggregate]] = field(default_factory=dict)
    routing: dict[str, dict[str, int]] = field(default_factory=dict)
    questions: list[QuestionScore] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def load_questions(path: Path) -> list[Question]:
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [Question(**row) for row in rows]


def score_question(q: Question, mode: str, result: QueryResult) -> QuestionScore:
    cited_docs = {c.doc_id for c in result.citations}
    if q.answerable and not result.refused:
        recall = sum(contains_fact(result.answer, f) for f in q.gold_facts) / len(q.gold_facts) if q.gold_facts else 1.0
        evidence = len(cited_docs & set(q.supporting_docs)) / len(q.supporting_docs) if q.supporting_docs else 1.0
    elif q.answerable:
        recall, evidence = 0.0, 0.0
    else:
        recall, evidence = None, None
    retrieved = None
    if q.answerable:
        found = " ".join(chunk.text for chunk in result.context)
        retrieved = sum(contains_fact(found, f) for f in q.gold_facts) / len(q.gold_facts) if q.gold_facts else 1.0
    return QuestionScore(
        id=q.id,
        type=q.type,
        mode=mode,
        routed_to=result.mode,
        refused=result.refused,
        refusal_correct=result.refused != q.answerable,
        fact_recall=recall,
        retrieval_recall=retrieved,
        evidence_recall=evidence,
        citations=len(result.citations),
        grounded_citations=sum(c.grounded for c in result.citations),
        prompt_tokens=result.prompt_tokens_estimate,
        latency_ms=result.latency_ms,
        answer=result.answer,
        reason=result.reason,
    )


def aggregate(scores: list[QuestionScore]) -> Aggregate:
    if not scores:
        return Aggregate()
    recalls = [s.fact_recall for s in scores if s.fact_recall is not None]
    retrieved = [s.retrieval_recall for s in scores if s.retrieval_recall is not None]
    evidence = [s.evidence_recall for s in scores if s.evidence_recall is not None]
    citations = sum(s.citations for s in scores)
    latencies = sorted(s.latency_ms for s in scores)
    p95 = latencies[min(len(latencies) - 1, round(0.95 * (len(latencies) - 1)))]
    return Aggregate(
        questions=len(scores),
        fact_recall=round(statistics.fmean(recalls), 3) if recalls else None,
        retrieval_recall=round(statistics.fmean(retrieved), 3) if retrieved else None,
        evidence_recall=round(statistics.fmean(evidence), 3) if evidence else None,
        citation_validity=round(sum(s.grounded_citations for s in scores) / citations, 3) if citations else None,
        refusal_correctness=round(sum(s.refusal_correct for s in scores) / len(scores), 3),
        mean_prompt_tokens=round(statistics.fmean(s.prompt_tokens for s in scores), 1),
        mean_latency_ms=round(statistics.fmean(latencies), 2),
        p95_latency_ms=round(p95, 2),
    )


def evaluate(engine: QueryEngine, questions: list[Question], modes: tuple[str, ...] = MODES) -> EvalReport:
    report = EvalReport(generator=engine.generator, store=engine.store.backend, graph=engine.store.stats())
    for mode in modes:
        scores = [score_question(q, mode, engine.query(q.question, mode)) for q in questions]
        report.questions += scores
        report.overall[mode] = aggregate(scores)
        report.by_type[mode] = {
            t: aggregate([s for s in scores if s.type == t]) for t in TYPES if any(s.type == t for s in scores)
        }
        if mode == "auto":
            for s in scores:
                report.routing.setdefault(s.type, {}).setdefault(s.routed_to, 0)
                report.routing[s.type][s.routed_to] += 1
    return report


def _fmt(value: float | None) -> str:
    return "-" if value is None else f"{value:.3f}"


def render_markdown(report: EvalReport) -> str:
    lines = [
        f"generator: {report.generator}, store: {report.store}, graph: "
        f"{report.graph.get('entities', 0)} entities, {report.graph.get('relations', 0)} relations, "
        f"{report.graph.get('communities', 0)} communities",
        "",
    ]
    lines.append(
        "| Mode | Fact recall | Retrieval recall | Evidence recall | Citation validity | Refusal correctness | "
        "Prompt tokens (mean) | Latency ms (mean / p95) |"
    )
    lines.append(
        "|------|-------------|------------------|-----------------|-------------------|---------------------|"
        "---------------------|--------------------------|"
    )
    for mode, agg in report.overall.items():
        lines.append(
            f"| {mode} | {_fmt(agg.fact_recall)} | {_fmt(agg.retrieval_recall)} | {_fmt(agg.evidence_recall)} | "
            f"{_fmt(agg.citation_validity)} | {_fmt(agg.refusal_correctness)} | "
            f"{agg.mean_prompt_tokens:.0f} | {agg.mean_latency_ms:.1f} / {agg.p95_latency_ms:.1f} |"
        )
    types = [t for t in TYPES if any(t in by for by in report.by_type.values())]
    answerable = [t for t in types if t != "unanswerable"]
    lines += ["", "Retrieval recall by question type (are the gold facts in the retrieved chunks?):", ""]
    lines.append("| Mode | " + " | ".join(answerable) + " |")
    lines.append("|------|" + "|".join("---" for _ in answerable) + "|")
    for mode, by in report.by_type.items():
        cells = [_fmt(by[t].retrieval_recall) if t in by else "-" for t in answerable]
        lines.append(f"| {mode} | " + " | ".join(cells) + " |")
    lines += ["", "Fact recall by question type (answerable questions); refusal correctness for unanswerable:", ""]
    lines.append("| Mode | " + " | ".join(types) + " |")
    lines.append("|------|" + "|".join("---" for _ in types) + "|")
    for mode, by in report.by_type.items():
        cells = []
        for t in types:
            agg = by.get(t)
            if agg is None:
                cells.append("-")
            elif t == "unanswerable":
                cells.append(_fmt(agg.refusal_correctness))
            else:
                cells.append(_fmt(agg.fact_recall))
        lines.append(f"| {mode} | " + " | ".join(cells) + " |")
    if report.routing:
        lines += ["", "Routing in auto mode (question type: mode chosen x count):", ""]
        for qtype, counts in report.routing.items():
            lines.append(f"- {qtype}: " + ", ".join(f"{m} x{n}" for m, n in sorted(counts.items())))
    return "\n".join(lines) + "\n"


def check_gate(
    report: EvalReport, min_fact_recall: float | None, min_refusal: float | None, mode: str = "auto"
) -> list[str]:
    if min_fact_recall is None and min_refusal is None:
        return []  # no gate was asked for
    agg = report.overall.get(mode)
    if agg is None:
        return [f"mode {mode} was not evaluated"]
    failures = []
    if min_fact_recall is not None and (agg.fact_recall or 0.0) < min_fact_recall:
        failures.append(f"{mode} fact recall {agg.fact_recall} < {min_fact_recall}")
    if min_refusal is not None and (agg.refusal_correctness or 0.0) < min_refusal:
        failures.append(f"{mode} refusal correctness {agg.refusal_correctness} < {min_refusal}")
    return failures
