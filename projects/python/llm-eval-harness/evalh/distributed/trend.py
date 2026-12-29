# Author: Animesh Kumar Dubey

"""`evalh trend`: read run.completed from evalh.runs and print the pass-rate and judge-score history of a suite.

The reader assigns every partition from the beginning and stops at the end offsets it saw at start, so
it is a bounded scan, not a subscription. It uses a throwaway group id and never commits.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from typing import Any

from . import messages as m
from .kafka_client import ClientFactory, KafkaSettings, partitions_of, watermark_offsets


@dataclass
class TrendScan:
    runs: list[dict[str, Any]]
    rejected: int = 0
    scanned: int = 0
    complete: bool = True  # False: the scan ran out of time before the end of the topic


def read_runs(settings: KafkaSettings, factory: ClientFactory, suite: str, timeout_s: float = 30.0) -> TrendScan:
    group = f"evalh-trend-{uuid.uuid4().hex[:8]}"
    reader = factory.consumer(settings.reader_consumer_config(f"{settings.client_id}-trend", group))
    scan = TrendScan(runs=[])
    try:
        ends: dict[tuple[str, int], int] = {}
        assignment = []
        for p in partitions_of(reader, settings.runs_topic, settings.metadata_timeout_s):
            tp = factory.topic_partition(settings.runs_topic, p)
            low, high = watermark_offsets(reader, tp, settings.metadata_timeout_s)
            if high > low:
                ends[(settings.runs_topic, p)] = high
                assignment.append(factory.topic_partition(settings.runs_topic, p, low))
        if not assignment:
            return scan
        reader.assign(assignment)
        deadline = time.monotonic() + timeout_s
        done: set[tuple[str, int]] = set()
        while len(done) < len(ends) and time.monotonic() < deadline:
            msg = reader.poll(0.5)
            if msg is None or msg.error() is not None:
                continue
            tp = (msg.topic(), msg.partition())
            scan.scanned += 1
            if msg.offset() + 1 >= ends.get(tp, 0):
                done.add(tp)
            key = msg.key().decode("utf-8", errors="replace") if msg.key() else ""
            if key != suite:
                continue
            try:
                scan.runs.append(m.decode(m.RUN_COMPLETED, msg.value(), msg.headers()))
            except m.MessageError:
                scan.rejected += 1
        scan.complete = len(done) == len(ends)
    finally:
        reader.close()
    # One suite's runs share a partition (key = suite name), so partition order is completion order.
    return scan


def _score(x: float | None) -> str:
    return "n/a" if x is None else f"{x:.2f}"


def format_trend(suite: str, scan: TrendScan, topic: str, last: int | None = None) -> str:
    runs = scan.runs[-last:] if last else scan.runs
    partial = [] if scan.complete else [
        f"note: partial: the scan of {topic} stopped after its time limit, newer runs may be missing"]
    if not runs:
        return "\n".join([f"Suite {suite}: no runs on {topic}", *partial])
    lines = [f"Suite {suite}: {len(scan.runs)} run(s) on {topic}" + (f", showing the last {len(runs)}" if last and
                                                                       len(scan.runs) > len(runs) else ""), "",
             f"{'Completed at':<26}{'Run id':<27}{'Target':<16}{'Git sha':<10}{'Pass rate':<11}{'Judge':<7}"
             f"{'Errors':<8}Gate"]
    for r in runs:
        s, g = r["summary"], r["gate"]
        gate = "n/a" if not g["evaluated"] else ("PASS" if g["passed"] else "FAIL")
        sha = (r["git_sha"] or "-")[:8]
        lines.append(f"{r['completed_at'][:23]:<26}{r['run_id'][:26]:<27}{r['target'][:15]:<16}{sha:<10}"
                     f"{s['pass_rate']:<11.3f}{_score(s['mean_judge_score']):<7}{s['trial_errors']:<8}{gate}")
    rates = [r["summary"]["pass_rate"] for r in runs]
    scores = [r["summary"]["mean_judge_score"] for r in runs if r["summary"]["mean_judge_score"] is not None]
    lines += ["", "Pass rate:   " + " -> ".join(f"{x:.3f}" for x in rates)]
    if scores:
        lines.append("Judge score: " + " -> ".join(f"{x:.2f}" for x in scores))
    if scan.rejected:
        lines.append(f"note: {scan.rejected} message(s) for this suite failed schema validation and were skipped")
    lines += partial
    return "\n".join(lines)


def format_case_trend(suite: str, rows: list[dict[str, Any]]) -> str:
    """Per-case pass rates over the last runs, from the case_pass_rate_trend view (rows oldest first per case)."""
    if not rows:
        return f"Suite {suite}: no case results in Postgres"
    by_case: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        by_case.setdefault(r["case_id"], []).append(r)
    runs = max(len(v) for v in by_case.values())
    width = max(len(c) for c in by_case) + 2
    lines = [f"Per-case pass rate, last {runs} run(s) (view case_pass_rate_trend)", "",
             f"{'Case':<{width}}{'Crit':<6}{'Pass rate, oldest to newest':<{max(30, 7 * runs + 2)}}"
             f"{'Change':<9}Rolling 5"]
    for case_id, hist in by_case.items():
        latest = hist[-1]
        series = " ".join(f"{h['pass_rate']:.2f}" for h in hist)
        change = "-" if latest["change"] is None else f"{latest['change']:+.2f}"
        lines.append(f"{case_id:<{width}}{'yes' if latest['critical'] else '':<6}{series:<{max(30, 7 * runs + 2)}}"
                     f"{change:<9}{latest['rolling_pass_rate_5']:.2f}")
    return "\n".join(lines)
