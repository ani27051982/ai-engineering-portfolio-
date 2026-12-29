# The evaluation harness: retrieval ablation (BM25, dense, hybrid) and answer metrics (citation
# precision and coverage, hallucination rate before and after the citation checker, refusal
# precision and recall, key-fact recall, latency) on the golden set, plus the regression gate.
#
# Author: Animesh Kumar Dubey

"""Evaluation over ``data/eval/golden.jsonl``. Metric definitions: data/SPEC.md.

Two named configurations exist so the gate can be shown to work in both directions, whatever the
environment says:

* ``good``: hybrid retrieval, the extractive stand-in generator, citation check on (the default
  service configuration);
* ``degraded``: BM25 only, a stand-in that cites the top chunk for every sentence (citation
  drift) and the citation check switched off. The gate must fail on it.

``service`` is the third: the retrieval mode, generator and citation check of the environment. It
is the one that evaluates a real model.
"""

from __future__ import annotations

import json
import math
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .assistant import Assistant, today
from .config import KafkaSettings, Settings
from .retrieval import MODES
from .store import MemoryStore

KS = (1, 3, 5, 10)
PROFILES: dict[str, dict[str, Any]] = {
    "good": {"ask_mode": "hybrid", "generator": "extractive", "citation_check": True},
    "degraded": {"ask_mode": "bm25", "generator": "misattributing", "citation_check": False},
    "service": {},
}
GATE_RECALL_DROP = 0.02
GATE_HALLUCINATION_RISE = 0.02
GATE_FALSE_REFUSAL_RISE = 0.02
GATE_KEY_FACT_DROP = 0.02


@dataclass(frozen=True)
class GoldenItem:
    id: str
    question: str
    as_of: str | None
    answerable: bool
    expected_chunk_ids: tuple[str, ...]
    expected_refusal: str | None
    key_facts: tuple[str, ...]
    tags: tuple[str, ...]


def load_golden(path: str | Path) -> list[GoldenItem]:
    items = []
    for n, line in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        d = json.loads(line)
        if d["answerable"] == bool(d["expected_refusal"]):
            raise ValueError(f"line {n}: answerable and expected_refusal disagree")
        items.append(GoldenItem(d["id"], d["question"], d.get("as_of"), d["answerable"],
                                tuple(d["expected_chunk_ids"]), d.get("expected_refusal"),
                                tuple(d.get("key_facts") or ()), tuple(d.get("tags") or ())))
    ids = [i.id for i in items]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate golden item ids")
    return items


# ---- metric primitives ------------------------------------------------------------------


def recall_at(ranked: list[str], relevant: set[str], k: int) -> float:
    return len(relevant & set(ranked[:k])) / len(relevant) if relevant else 0.0


def precision_at(ranked: list[str], relevant: set[str], k: int) -> float:
    return len(relevant & set(ranked[:k])) / k


def reciprocal_rank(ranked: list[str], relevant: set[str], depth: int = 10) -> float:
    for i, cid in enumerate(ranked[:depth], start=1):
        if cid in relevant:
            return 1.0 / i
    return 0.0


def ndcg_at(ranked: list[str], relevant: set[str], k: int = 10) -> float:
    dcg = sum(1.0 / math.log2(i + 1) for i, cid in enumerate(ranked[:k], start=1) if cid in relevant)
    ideal = sum(1.0 / math.log2(i + 1) for i in range(1, min(len(relevant), k) + 1))
    return dcg / ideal if ideal else 0.0


def percentile(values: list[float], p: float) -> float:
    """Nearest-rank percentile."""
    if not values:
        return 0.0
    s = sorted(values)
    return s[max(0, math.ceil(p / 100.0 * len(s)) - 1)]


def _r(x: float) -> float:
    return round(x, 4)


def _div(a: float, b: float) -> float:
    return a / b if b else 0.0


# ---- harness ------------------------------------------------------------------------------


def offline_settings(base: Settings, profile: str) -> Settings:
    """The profile applied to ``base`` with every external service switched off, so an
    evaluation never writes audit rows or events and never reads a cache."""
    if profile not in PROFILES:
        raise ValueError(f"unknown configuration {profile!r}; use one of {', '.join(PROFILES)}")
    return base.with_(database_url="", redis_url="", search_backend="memory", kafka=KafkaSettings(),
                      **PROFILES[profile]).validate()


def build_eval_assistant(base: Settings, profile: str, backend: str = "memory") -> Assistant:
    """``backend="postgres"`` keeps DATABASE_URL and ranks in SQL (full-text search and pgvector)
    in its own schema ``<DB_SCHEMA>_eval``; audit rows land there, never in the service schema."""
    if backend == "postgres":
        from .pgstore import PgStore

        if not base.database_url:
            raise ValueError("the postgres evaluation backend needs DATABASE_URL")
        s = offline_settings(base, profile).with_(database_url=base.database_url, search_backend="postgres",
                                                  db_schema=f"{base.db_schema}_eval"[:63])
        a = Assistant(s, store=PgStore(s))
    else:
        a = Assistant(offline_settings(base, profile), store=MemoryStore())
    a.load_exactly_the_folder()
    return a


class EvaluationError(ValueError):
    """The run says nothing about the configuration, for example because a service was down."""


def evaluate(assistant: Assistant, golden: list[GoldenItem], *, profile: str = "custom", k: int = 5,
             include_items: bool = True) -> dict:
    s = assistant.settings
    answerable = [g for g in golden if g.answerable]
    unanswerable = [g for g in golden if not g.answerable]

    # retrieval ablation: the same questions through each retriever, depth 10
    retrieval: dict[str, dict[str, float]] = {}
    ranked_by_mode: dict[str, dict[str, list[str]]] = {}
    ks = sorted(set(KS) | {k})
    for mode in MODES:
        sums: dict[str, float] = {}
        ranked_by_mode[mode] = {}
        for g in answerable:
            res = assistant.search(g.question, max(10, k), mode, g.as_of)
            if res["ranking_note"]:
                raise EvaluationError(f"evaluation stopped at {g.id}: {res['ranking_note']}")
            ranked = [r["chunk_id"] for r in res["results"]]
            ranked_by_mode[mode][g.id] = ranked
            rel = set(g.expected_chunk_ids)
            for kk in ks:
                sums[f"recall@{kk}"] = sums.get(f"recall@{kk}", 0.0) + recall_at(ranked, rel, kk)
                sums[f"precision@{kk}"] = sums.get(f"precision@{kk}", 0.0) + precision_at(ranked, rel, kk)
            sums["mrr"] = sums.get("mrr", 0.0) + reciprocal_rank(ranked, rel)
            sums["ndcg@10"] = sums.get("ndcg@10", 0.0) + ndcg_at(ranked, rel, 10)
        retrieval[mode] = {name: _r(v / len(answerable)) for name, v in sums.items()}

    # answers: the whole ask path, cache off
    c = {"cited": 0, "cited_relevant": 0, "relevant_total": 0, "relevant_cited": 0, "final_sent": 0,
         "final_valid": 0, "final_unsupported": 0, "pre_sent": 0, "pre_unsupported": 0, "refused": 0,
         "refused_unanswerable": 0, "refused_answerable": 0, "right_reason": 0, "facts": 0, "facts_found": 0}
    by_reason: dict[str, int] = {}
    latencies: list[float] = []
    items = []
    for g in golden:
        t0 = time.perf_counter()
        res = assistant.ask(g.question, g.as_of, use_cache=False)
        latencies.append((time.perf_counter() - t0) * 1000.0)
        # the response holds the kept sentences and only the number of the removed ones, which
        # were all unsupported
        sentences = res["sentences"]
        generated = len(sentences) + res["removed_sentences"]
        unsupported = sum(1 for x in sentences if not x["supported"])
        c["pre_sent"] += generated
        c["pre_unsupported"] += unsupported + res["removed_sentences"]
        cited = [ci["chunk_id"] for ci in res["citations"]]
        rel = set(g.expected_chunk_ids)
        facts_found = []
        if res["refused"]:
            c["refused"] += 1
            by_reason[res["refusal_reason"]] = by_reason.get(res["refusal_reason"], 0) + 1
            if g.answerable:
                c["refused_answerable"] += 1
                outcome = "false_refusal"
            else:
                c["refused_unanswerable"] += 1
                right = res["refusal_reason"] == g.expected_refusal
                c["right_reason"] += int(right)
                outcome = "correct_refusal" if right else "refused_wrong_reason"
        else:
            c["final_sent"] += len(sentences)
            c["final_valid"] += sum(1 for x in sentences if x["issue"] not in ("no_citation", "citation_not_retrieved"))
            c["final_unsupported"] += unsupported
            if g.answerable:
                c["cited"] += len(cited)
                c["cited_relevant"] += sum(1 for x in cited if x in rel)
                c["relevant_total"] += len(rel)
                c["relevant_cited"] += len(rel & set(cited))
                answer = res["answer"].lower()
                facts_found = [f for f in g.key_facts if f.lower() in answer]
                outcome = "answered" if len(facts_found) == len(g.key_facts) else "answered_missing_facts"
            else:
                outcome = "missed_refusal"
        if g.answerable:
            c["facts"] += len(g.key_facts)
            c["facts_found"] += len(facts_found)
        if include_items:
            ranked = ranked_by_mode[s.ask_mode].get(g.id, [])
            items.append({
                "id": g.id, "question": g.question, "as_of": g.as_of, "answerable": g.answerable,
                "tags": list(g.tags), "outcome": outcome, "refused": res["refused"],
                "refusal_reason": res["refusal_reason"], "expected_refusal": g.expected_refusal,
                "expected_chunk_ids": list(g.expected_chunk_ids), "retrieved_top5": ranked[:5],
                "hit@5": bool(rel & set(ranked[:5])) if g.answerable else None,
                "cited_chunk_ids": cited, "key_facts": list(g.key_facts), "key_facts_found": facts_found,
                "sentences": generated, "unsupported_sentences": unsupported + res["removed_sentences"],
                "answer": res["answer"],
            })

    answers = {
        "citation_precision": _r(_div(c["cited_relevant"], c["cited"])),
        "citation_recall": _r(_div(c["relevant_cited"], c["relevant_total"])),
        "citation_coverage": _r(_div(c["final_valid"], c["final_sent"])),
        "hallucination_rate_pre": _r(_div(c["pre_unsupported"], c["pre_sent"])),
        "hallucination_rate_residual": _r(_div(c["final_unsupported"], c["final_sent"])),
        "refusal_precision": _r(_div(c["refused_unanswerable"], c["refused"])),
        "refusal_recall": _r(_div(c["refused_unanswerable"], len(unanswerable))),
        "refusal_reason_accuracy": _r(_div(c["right_reason"], len(unanswerable))),
        "false_refusal_rate": _r(_div(c["refused_answerable"], len(answerable))),
        "key_fact_recall": _r(_div(c["facts_found"], c["facts"])),
        "answered": len(golden) - c["refused"],
        "refused": c["refused"],
        "sentences_generated": c["pre_sent"],
        "sentences_final": c["final_sent"],
    }
    report = {
        "config": {
            "name": profile, "answer_mode": s.ask_mode, "generator": assistant.generator.name,
            "citation_check": s.citation_check, "embedder": assistant.embedder.name,
            "search_backend": assistant.index.backend, "min_support": s.min_support,
            "citation_support": s.citation_support, "rrf_k": s.rrf_k, "k": k,
            "corpus_version": assistant.corpus_version, "items": len(golden), "answerable": len(answerable),
            "unanswerable": len(unanswerable),
        },
        "retrieval": retrieval,
        "answers": answers,
        "refusals_by_reason": dict(sorted(by_reason.items())),
        "latency_ms": {"p50": round(percentile(latencies, 50), 3), "p95": round(percentile(latencies, 95), 3)},
    }
    if include_items:
        report["items"] = items
    return report


def summary(report: dict) -> dict:
    """The report without per-item rows and latency: what a baseline file keeps."""
    return {k: v for k, v in report.items() if k not in ("items", "latency_ms")}


# ---- gate ----------------------------------------------------------------------------------


def gate(report: dict, baseline: dict) -> dict:
    """Compare a report with a baseline. Fails when recall@5 of the answer mode or key-fact recall
    drops by more than 0.02, when the hallucination rate before or after the check or the false
    refusal rate rises by more than 0.02, or when refusal recall drops at all. With the check on,
    the rate after it is 0 by construction; the rate before it shows a generator that invents.

    Reports on another golden set or corpus cannot be compared: ``comparable`` is False then."""
    differs = [f"{key} {baseline['config'].get(key)} in the baseline, {report['config'].get(key)} now"
               for key in ("items", "answerable", "unanswerable", "corpus_version")
               if baseline["config"].get(key) != report["config"].get(key)]
    if differs:
        return {"passed": False, "comparable": False, "differences": differs, "checks": [],
                "configuration": report["config"]["name"], "evaluated_at": today().isoformat()}
    cur_mode, base_mode = report["config"]["answer_mode"], baseline["config"]["answer_mode"]
    cur_r5 = report["retrieval"][cur_mode]["recall@5"]
    base_r5 = baseline["retrieval"][base_mode]["recall@5"]
    cur_rr = report["answers"]["refusal_recall"]
    base_rr = baseline["answers"]["refusal_recall"]

    def limit(metric: str, allowed: float, rise: bool) -> dict:
        base, cur = baseline["answers"][metric], report["answers"][metric]
        worse = cur - base if rise else base - cur
        return {"metric": metric, "baseline": base, "current": cur,
                "rule": f"{'rise' if rise else 'drop'} <= {allowed}", "passed": worse <= allowed + 1e-9}

    checks = [
        {"metric": f"recall@5 ({cur_mode} vs baseline {base_mode})", "baseline": base_r5, "current": cur_r5,
         "rule": f"drop <= {GATE_RECALL_DROP}", "passed": cur_r5 >= base_r5 - GATE_RECALL_DROP - 1e-9},
        limit("hallucination_rate_residual", GATE_HALLUCINATION_RISE, rise=True),
        limit("hallucination_rate_pre", GATE_HALLUCINATION_RISE, rise=True),
        {"metric": "refusal_recall", "baseline": base_rr, "current": cur_rr, "rule": "no drop",
         "passed": cur_rr >= base_rr - 1e-9},
        limit("false_refusal_rate", GATE_FALSE_REFUSAL_RISE, rise=True),
        limit("key_fact_recall", GATE_KEY_FACT_DROP, rise=False),
    ]
    return {"passed": all(ch["passed"] for ch in checks), "comparable": True, "checks": checks,
            "configuration": report["config"]["name"], "evaluated_at": today().isoformat()}


# ---- printing ------------------------------------------------------------------------------


def format_report(report: dict, k: int = 5) -> str:
    cfg = report["config"]
    lines = [f"configuration {cfg['name']}: answer mode {cfg['answer_mode']}, generator {cfg['generator']}, "
             f"citation check {'on' if cfg['citation_check'] else 'off'}, embedder {cfg['embedder']}, "
             f"backend {cfg['search_backend']}",
             f"golden set: {cfg['items']} items ({cfg['answerable']} answerable, {cfg['unanswerable']} unanswerable)",
             "", "retrieval (answerable items)"]
    cols = [f"recall@{x}" for x in (1, 3, k, 10)] + [f"precision@{k}", "mrr", "ndcg@10"]
    cols = list(dict.fromkeys(cols))
    lines.append(f"  {'mode':<8}" + "".join(f"{c:>13}" for c in cols))
    for mode in MODES:
        row = report["retrieval"][mode]
        lines.append(f"  {mode:<8}" + "".join(f"{row[c]:>13.4f}" for c in cols))
    a = report["answers"]
    lines += ["", "answers"]
    for key in ("citation_precision", "citation_recall", "citation_coverage", "hallucination_rate_pre",
                "hallucination_rate_residual", "refusal_precision", "refusal_recall", "refusal_reason_accuracy",
                "false_refusal_rate", "key_fact_recall"):
        lines.append(f"  {key:<30}{a[key]:>8.4f}")
    lines.append(f"  {'answered / refused':<30}{a['answered']:>4} / {a['refused']}")
    reasons = ", ".join(f"{r} {n}" for r, n in report["refusals_by_reason"].items())
    lines.append(f"  refusals by reason: {reasons or 'none'}")
    lat = report.get("latency_ms")
    if lat:
        lines.append(f"  latency p50 {lat['p50']:.2f} ms, p95 {lat['p95']:.2f} ms (whole ask path, this machine)")
    return "\n".join(lines)


def format_gate(result: dict) -> str:
    if not result["comparable"]:
        return "\n".join([f"gate for configuration {result['configuration']}: NOT COMPARABLE",
                          *(f"  {d}" for d in result["differences"]),
                          "  the baseline was made on other data: review the change, then rewrite it (make goldens)"])
    lines = [f"gate for configuration {result['configuration']}: {'PASSED' if result['passed'] else 'FAILED'}"]
    for ch in result["checks"]:
        mark = "ok  " if ch["passed"] else "FAIL"
        lines.append(f"  {mark} {ch['metric']:<44} baseline {ch['baseline']:.4f}  current {ch['current']:.4f}"
                     f"  ({ch['rule']})")
    return "\n".join(lines)
