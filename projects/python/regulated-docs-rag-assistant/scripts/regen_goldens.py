# Regenerates the regression goldens in tests/fixtures from the committed corpus and golden set:
# the two evaluation reports (without latency), the corpus and retrieval fingerprint, and, with
# --baseline, the gate baseline in baselines/baseline.json.
#
# Author: Animesh Kumar Dubey

"""Run after an intended behaviour change, review the diff, commit it:

    python -m scripts.regen_goldens            # tests/fixtures/*.json
    python -m scripts.regen_goldens --baseline # also baselines/baseline.json
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import date
from pathlib import Path

from regrag.config import PROJECT_ROOT, KafkaSettings, Settings
from regrag.evaluation import build_eval_assistant, evaluate, load_golden, summary

FIXTURES = PROJECT_ROOT / "tests" / "fixtures"
BASELINE = PROJECT_ROOT / "baselines" / "baseline.json"
FINGERPRINT_DAY = date(2026, 12, 1)
PROBE_QUERIES = (
    "How often are high risk customers reviewed?",
    "chargeback time limit card scheme",
    "personal data breach notification to the supervisory authority",
    "deletion run for expired data",
    "exit plan for critical outsourcing",
)
PROBE_CHUNKS = ("kyc-cdd-policy:3.1:3.2:1", "data-retention-policy:1.0:3:1", "card-dispute-handling:1.5:5:1")


def stable_report(report: dict) -> dict:
    """The report minus everything that depends on the machine (latency)."""
    return {k: v for k, v in report.items() if k != "latency_ms"}


def fingerprint(assistant) -> dict:
    idx = assistant.index
    out = {
        "chunks": [{"chunk_id": c.chunk_id, "words": c.words} for c in sorted(idx.chunks.values(),
                                                                               key=lambda c: c.chunk_id)],
        "vectors": {cid: [round(float(x), 6) for x in idx.vectors[cid][:8]] for cid in PROBE_CHUNKS},
        "rankings": {},
    }
    for q in PROBE_QUERIES:
        out["rankings"][q] = {
            mode: [[h.chunk.chunk_id, round(h.score, 6)] for h in idx.search(q, mode, 3, FINGERPRINT_DAY)]
            for mode in ("bm25", "dense", "hybrid")
        }
    return out


def build_all() -> dict[str, dict]:
    settings = Settings(kafka=KafkaSettings()).validate()
    golden = load_golden(settings.golden_path)
    reports = {}
    for profile in ("good", "degraded"):
        a = build_eval_assistant(settings, profile)
        reports[profile] = evaluate(a, golden, profile=profile)
    return {
        "eval_report_good.json": stable_report(reports["good"]),
        "eval_report_degraded.json": stable_report(reports["degraded"]),
        "corpus_fingerprint.json": fingerprint(build_eval_assistant(settings, "good")),
        "_baseline": summary(reports["good"]),
    }


def _write(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline", action="store_true", help="also rewrite baselines/baseline.json")
    args = p.parse_args()
    logging.disable(logging.INFO)
    out = build_all()
    for name, data in out.items():
        if name.startswith("_"):
            continue
        _write(FIXTURES / name, data)
        print(f"wrote tests/fixtures/{name}")
    if args.baseline:
        _write(BASELINE, out["_baseline"])
        print("wrote baselines/baseline.json")


if __name__ == "__main__":
    main()
