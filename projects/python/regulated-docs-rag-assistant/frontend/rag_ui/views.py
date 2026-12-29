# Pure functions that turn API bodies into table rows and labels; no Streamlit calls, so they
# are unit tested directly.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

REASON_TEXT = {
    "NO_EVIDENCE": "No evidence: the policies in force do not support an answer.",
    "OUT_OF_SCOPE": "Out of scope: not about Northwind Payments policies.",
    "REQUIRES_PROFESSIONAL_ADVICE": "Needs professional advice or a case decision.",
    "PII_DETECTED": "Personal data detected: the question was not processed or stored as typed.",
    "UNSUPPORTED_ANSWER": "No answer that the cited text supports could be given.",
}

ANSWER_METRICS = (
    ("citation_precision", "Citation precision"),
    ("citation_coverage", "Citation coverage"),
    ("hallucination_rate_pre", "Hallucination (before check)"),
    ("hallucination_rate_residual", "Hallucination (after check)"),
    ("refusal_precision", "Refusal precision"),
    ("refusal_recall", "Refusal recall"),
    ("false_refusal_rate", "False refusal rate"),
    ("key_fact_recall", "Key-fact recall"),
)

RETRIEVAL_COLUMNS = ("recall@1", "recall@3", "recall@5", "recall@10", "precision@5", "mrr", "ndcg@10")


def refusal_label(reason: str | None) -> str:
    return REASON_TEXT.get(reason or "", reason or "")


def chip_label(citation: dict) -> str:
    return f"{citation['doc_id']} \u00a7{citation['section']} (v{citation['version']})"


def answer_notes(answer: dict) -> list[str]:
    """What the reader should know about how this answer was made. The text of a removed sentence
    is not part of the response, only the number."""
    notes = []
    removed = answer.get("removed_sentences") or 0
    if removed:
        notes.append(f"{removed} sentence{'s' if removed > 1 else ''} removed by the citation check.")
    if answer.get("citation_check") is False:
        notes.append("The citation check is off: sentences and citations are shown as generated.")
    if answer.get("ranking_note"):
        notes.append(answer["ranking_note"])
    return notes


def sentence_rows(answer: dict) -> list[dict]:
    return [
        {
            "sentence": s["text"],
            "citations": " ".join(s["markers"]),
            "supported": s["supported"],
            "overlap": s["overlap"],
            "issue": s["issue"] or "",
        }
        for s in answer.get("sentences", [])
    ]


def retrieval_rows(answer_or_search: dict) -> list[dict]:
    rows = answer_or_search.get("retrieval") or answer_or_search.get("results") or []
    return [
        {
            "rank": r["rank"],
            "chunk": r["chunk_id"],
            "heading": r["heading"],
            "score": r["score"],
            "bm25 rank": (r.get("lexical") or {}).get("rank"),
            "dense rank": (r.get("dense") or {}).get("rank"),
        }
        for r in rows
    ]


def rank_comparison(hybrid: dict, bm25: dict, dense: dict) -> list[dict]:
    """One row per chunk that any retriever put in its top k, with each retriever's rank."""
    ranks: dict[str, dict] = {}
    for name, body in (("fused", hybrid), ("bm25", bm25), ("dense", dense)):
        for r in body["results"]:
            row = ranks.setdefault(
                r["chunk_id"],
                {"chunk": r["chunk_id"], "heading": r["heading"], "fused": None, "bm25": None, "dense": None},
            )
            row[name] = r["rank"]
    big = 10**6
    return sorted(ranks.values(), key=lambda r: (r["fused"] or big, r["bm25"] or big, r["dense"] or big))


def retrieval_table(report: dict) -> list[dict]:
    return [
        {"mode": mode, **{c: report["retrieval"][mode].get(c) for c in RETRIEVAL_COLUMNS}}
        for mode in ("hybrid", "bm25", "dense")
    ]


def best_mode(report: dict, metric: str = "recall@5") -> str:
    return max(("hybrid", "bm25", "dense"), key=lambda m: (report["retrieval"][m][metric], m == "hybrid"))


def outcome_rows(report: dict, outcome: str | None = None) -> list[dict]:
    rows = []
    for i in report.get("items", []):
        if outcome and i["outcome"] != outcome:
            continue
        rows.append(
            {
                "id": i["id"],
                "outcome": i["outcome"],
                "question": i["question"],
                "refusal": i["refusal_reason"] or "",
                "expected": i["expected_refusal"] or "",
                "hit@5": i["hit@5"],
                "facts": f"{len(i['key_facts_found'])}/{len(i['key_facts'])}",
            }
        )
    return rows


def outcome_counts(report: dict) -> dict[str, int]:
    counts: dict[str, int] = {}
    for i in report.get("items", []):
        counts[i["outcome"]] = counts.get(i["outcome"], 0) + 1
    return dict(sorted(counts.items()))
