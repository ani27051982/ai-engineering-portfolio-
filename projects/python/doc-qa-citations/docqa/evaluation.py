# Author: Animesh Kumar Dubey

"""Retrieval and answer evaluation against a labelled query set."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path

from .retrieval import Hit
from .service import DocQA

PageId = tuple[str, int]  # (document slug, page number)


@dataclass(frozen=True)
class EvalQuery:
    id: str
    query: str
    relevant: frozenset[PageId]
    answerable: bool


def load_queries(path: Path) -> list[EvalQuery]:
    queries = []
    for line_no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        item = json.loads(line)
        relevant = frozenset((str(slug), int(page)) for slug, page in item.get("relevant", []))
        answerable = bool(item.get("answerable", bool(relevant)))
        if answerable and not relevant:
            raise ValueError(f"line {line_no}: answerable query {item['id']} has no relevant pages")
        queries.append(EvalQuery(item["id"], item["query"], relevant, answerable))
    return queries


# Metrics (binary relevance at page level) --------------------------------------------------

def recall_at_k(ranked: list[PageId], relevant: frozenset[PageId], k: int) -> float:
    return len(set(ranked[:k]) & relevant) / len(relevant) if relevant else 0.0


def reciprocal_rank(ranked: list[PageId], relevant: frozenset[PageId], k: int) -> float:
    for i, page in enumerate(ranked[:k], start=1):
        if page in relevant:
            return 1.0 / i
    return 0.0


def ndcg_at_k(ranked: list[PageId], relevant: frozenset[PageId], k: int) -> float:
    dcg = sum(1.0 / math.log2(i + 1) for i, page in enumerate(ranked[:k], start=1)
              if page in relevant)
    ideal = sum(1.0 / math.log2(i + 1) for i in range(1, min(len(relevant), k) + 1))
    return dcg / ideal if ideal else 0.0


def ranked_pages(hits: list[Hit]) -> list[PageId]:
    """Chunk ranking to page ranking: keep the first occurrence of each page."""
    seen: list[PageId] = []
    for hit in hits:
        page = (hit.chunk.slug, hit.chunk.page)
        if page not in seen:
            seen.append(page)
    return seen


# Runner -------------------------------------------------------------------------------------

RECALL_KS = (1, 3, 5)
MRR_K = 10
NDCG_K = 5


def evaluate(qa: DocQA, queries: list[EvalQuery], answer_k: int | None = None,
             modes: tuple[str, ...] | None = None, ask_mode: str | None = None) -> dict:
    """Retrieval metrics for every mode the store supports (the pg modes only with
    PostgreSQL), then answer metrics with ``ask_mode`` (default: the service's)."""
    modes = modes or qa.retriever.modes()
    ask_mode = ask_mode or qa.ask_mode
    answerable = [q for q in queries if q.answerable]
    unanswerable = [q for q in queries if not q.answerable]
    depth = max(MRR_K, NDCG_K, *RECALL_KS) * 5  # chunks, enough to fill the page ranking

    retrieval: dict[str, dict[str, float]] = {}
    for mode in modes:
        sums = {f"recall@{k}": 0.0 for k in RECALL_KS} | {f"mrr@{MRR_K}": 0.0,
                                                          f"ndcg@{NDCG_K}": 0.0}
        for q in answerable:
            pages = ranked_pages(qa.search(q.query, mode, depth))
            for k in RECALL_KS:
                sums[f"recall@{k}"] += recall_at_k(pages, q.relevant, k)
            sums[f"mrr@{MRR_K}"] += reciprocal_rank(pages, q.relevant, MRR_K)
            sums[f"ndcg@{NDCG_K}"] += ndcg_at_k(pages, q.relevant, NDCG_K)
        retrieval[mode] = {name: round(v / len(answerable), 4) if answerable else 0.0
                           for name, v in sums.items()}

    slug_of = {d.id: d.slug for d in qa.store.list_documents()}
    details = []
    answered = supported = sentences_total = sentences_valid = 0
    citations_total = citations_relevant = 0
    refused_correctly = 0
    for q in queries:
        result = qa.ask(q.query, answer_k, ask_mode)
        cited = [(slug_of.get(c.doc_id, c.doc_id), c.page) for c in result.citations]
        details.append({
            "id": q.id, "query": q.query, "answerable": q.answerable,
            "refused": result.refused, "support": round(result.support, 4),
            "answer": result.answer, "cited_pages": [list(p) for p in cited],
        })
        if not q.answerable:
            refused_correctly += int(result.refused)
            continue
        if result.refused:
            continue
        answered += 1
        parsed = result.sentences + result.dropped
        sentences_total += len(parsed)
        sentences_valid += sum(s.valid for s in parsed)
        citations_total += len(cited)
        citations_relevant += sum(p in q.relevant for p in cited)
        supported += int(any(p in q.relevant for p in cited))

    def ratio(a: int, b: int) -> float:
        return round(a / b, 4) if b else 0.0

    return {
        "queries": len(queries),
        "answerable": len(answerable),
        "unanswerable": len(unanswerable),
        "store": qa.store.kind,
        "embedder": qa.embedder.name,
        "generator": qa.answerer.name,
        "ask_mode": ask_mode,
        "retrieval": retrieval,
        "answers": {
            "answered": answered,
            "answer_rate": ratio(answered, len(answerable)),
            "citation_validity": ratio(sentences_valid, sentences_total),
            "citation_page_precision": ratio(citations_relevant, citations_total),
            "answers_citing_a_relevant_page": ratio(supported, len(answerable)),
            "refused_unanswerable": refused_correctly,
            "refusal_accuracy": ratio(refused_correctly, len(unanswerable)),
        },
        "support_sweep": support_sweep(details),
        "details": details,
    }


SWEEP = (0.3, 0.35, 0.4, 0.45, 0.5, 0.55, 0.6)


def support_sweep(details: list[dict], thresholds: tuple[float, ...] = SWEEP) -> list[dict]:
    """What the support gate alone would do at other MIN_SUPPORT values.

    Uses the support score recorded for every query, so it shows the trade-off between
    answering paraphrased questions and refusing unanswerable ones.
    """
    answerable = [d["support"] for d in details if d["answerable"]]
    unanswerable = [d["support"] for d in details if not d["answerable"]]
    return [
        {
            "min_support": t,
            "answerable_passing_gate": sum(s >= t for s in answerable),
            "unanswerable_refused_by_gate": sum(s < t for s in unanswerable),
        }
        for t in thresholds
    ]


def format_report(report: dict) -> str:
    keys = list(next(iter(report["retrieval"].values())).keys())
    header = "| Mode | " + " | ".join(keys) + " |"
    lines = [
        f"{report['queries']} queries ({report['answerable']} answerable, "
        f"{report['unanswerable']} unanswerable); store {report['store']}, "
        f"embedder {report['embedder']}, generator {report['generator']}, "
        f"answers from mode {report['ask_mode']}",
        "",
        header,
        "|" + "---|" * (len(keys) + 1),
    ]
    for mode, metrics in report["retrieval"].items():
        lines.append(f"| {mode} | " + " | ".join(f"{metrics[k]:.3f}" for k in keys) + " |")
    a = report["answers"]
    lines += [
        "",
        "| Answer metric | Value |",
        "|---|---|",
        f"| Answerable queries answered | {a['answered']} of {report['answerable']} |",
        f"| Answer sentences with a valid citation | {a['citation_validity']:.3f} |",
        f"| Citations pointing to a labelled relevant page | {a['citation_page_precision']:.3f} |",
        f"| Answerable queries with at least one relevant citation | "
        f"{a['answers_citing_a_relevant_page']:.3f} |",
        f"| Unanswerable queries refused | {a['refused_unanswerable']} of "
        f"{report['unanswerable']} |",
        "",
        "| MIN_SUPPORT | Answerable passing the gate | Unanswerable refused by the gate |",
        "|---|---|---|",
    ]
    for row in report["support_sweep"]:
        lines.append(
            f"| {row['min_support']:.2f} | {row['answerable_passing_gate']} of "
            f"{report['answerable']} | {row['unanswerable_refused_by_gate']} of "
            f"{report['unanswerable']} |"
        )
    return "\n".join(lines)
