# Author: Animesh Kumar Dubey

"""Coordinator: fans a run out to workers over Kafka and collects the scored trials back.

1. Record the end offsets of evalh.results and the dead-letter topic, and assign a reader to them, so
   it sees every message produced from now on and none of the history (no consumer group needed).
2. Publish one trial.requested per (case, trial) to evalh.trials, keyed by '<run_id>:<case_id>'.
3. Read trial.completed for this run id, dropping duplicates by trial id, and dead letters for this
   run id (counted as errors), until every trial is accounted for or the timeout marks the rest as
   errors.
4. Aggregate exactly as the in-process runner does, so reports and the gate are unchanged.
"""

from __future__ import annotations

import time
import uuid
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from ..report import aggregate, trial_errors
from ..runner import plan_jobs, run_meta
from ..suite import Suite
from ..trace import Trace
from . import messages as m
from .kafka_client import (ClientFactory, watermark_offsets, DeliveryError, KafkaSettings, MessageRefused,
                           partitions_of, produce, produce_and_wait)


@dataclass
class CollectStats:
    expected: int = 0
    received: int = 0
    duplicates_dropped: int = 0
    dead_lettered: int = 0
    timed_out: int = 0
    rejected: int = 0           # messages for this run that failed schema validation
    other_runs_skipped: int = 0
    per_worker: Counter = field(default_factory=Counter)
    agent_labels: set[str] = field(default_factory=set)
    judge_labels: set[str] = field(default_factory=set)


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]


def _error_outcome(trial: int, seed: int, reason: str) -> dict[str, Any]:
    return {"trial": trial, "seed": seed, "passed": False, "failures": [f"error: {reason}"], "checks": [],
            "judge": None, "trace": Trace(error=reason).to_dict()}


class Coordinator:
    def __init__(self, settings: KafkaSettings, factory: ClientFactory, *, transport: str = "kafka",
                 log: Callable[[str], None] | None = None):
        self.settings, self.factory, self.transport = settings, factory, transport
        self.log = log or (lambda line: None)

    def run(self, suite: Suite, target_name: str, *, trials: int | None = None, seed: int = 7,
            timeout_s: float = 600.0, run_id: str | None = None) -> dict[str, Any]:
        run_id = run_id or new_run_id()
        jobs = plan_jobs(suite, trials, seed)
        n_trials = trials or suite.trials
        client_id = f"{self.settings.client_id}-coordinator-{run_id}"
        reader = self.factory.consumer(self.settings.reader_consumer_config(client_id, f"evalh-coordinator-{run_id}"))
        producer = self.factory.producer(self.settings.producer_config(client_id))
        started = time.monotonic()
        try:
            self._assign_at_end(reader, [self.settings.results_topic, self.settings.dlq_topic])
            expires = datetime.now(timezone.utc) + timedelta(seconds=timeout_s)
            self._publish_requests(producer, suite, target_name, run_id, jobs, expires)
            self.log(f"Published {len(jobs)} trial requests to {self.settings.trials_topic} (run {run_id})")
            outcomes, stats = self._collect(reader, run_id, jobs, timeout_s)
        finally:
            reader.close()
            producer.flush(5)
        per_case: dict[str, list[dict[str, Any]]] = {c.id: [] for c in suite.cases}
        for case, trial, _ in jobs:
            per_case[case.id].append(outcomes[(case.id, trial)])
        agent_label = " + ".join(sorted(stats.agent_labels)) or "unknown (no results)"
        judge_label = " + ".join(sorted(stats.judge_labels)) or "unknown (no results)"
        meta = run_meta(suite, target_name, agent_label, judge_label, n_trials, seed, len(stats.per_worker))
        results = aggregate(meta, suite.cases, per_case)
        results["distributed"] = {
            "transport": self.transport,
            "run_id": run_id,
            "trials_topic": self.settings.trials_topic,
            "results_topic": self.settings.results_topic,
            "workers": dict(sorted(stats.per_worker.items())),
            "expected": stats.expected,
            "received": stats.received,
            "duplicates_dropped": stats.duplicates_dropped,
            "dead_lettered": stats.dead_lettered,
            "timed_out": stats.timed_out,
            "rejected": stats.rejected,
            "wall_time_s": round(time.monotonic() - started, 3),
        }
        if len(stats.judge_labels) > 1 or len(stats.agent_labels) > 1:
            results["distributed"]["warning"] = "workers used different agent models or judges"
        return results

    def _assign_at_end(self, reader: Any, topics: list[str]) -> None:
        assignment = []
        for topic in topics:
            for p in partitions_of(reader, topic, self.settings.metadata_timeout_s):
                tp = self.factory.topic_partition(topic, p)
                _, high = watermark_offsets(reader, tp, self.settings.metadata_timeout_s)
                assignment.append(self.factory.topic_partition(topic, p, high))
        reader.assign(assignment)

    def _publish_requests(self, producer: Any, suite: Suite, target_name: str, run_id: str,
                          jobs: list[tuple[Any, int, int]], expires: datetime) -> None:
        errors: list[str] = []

        def on_delivery(err: Any, msg: Any) -> None:
            if err is not None:
                errors.append(str(err))

        now, exp = m.now_iso(), expires.isoformat(timespec="milliseconds")
        for case, trial, seed in jobs:
            payload = {
                "schema_version": m.SCHEMA_VERSION, "type": m.TRIAL_REQUESTED,
                "run_id": run_id, "trial_id": f"{run_id}:{case.id}:{trial}", "suite": suite.suite,
                "target": target_name, "case_id": case.id, "trial": trial, "seed": seed,
                "case": case.model_dump(mode="json", by_alias=True, exclude_none=True),
                "requested_at": now, "expires_at": exp,
            }
            value, headers = m.encode(m.TRIAL_REQUESTED, payload, producer_id="coordinator")
            # Key run id + case id: all trials of one case go to one partition, in trial order.
            produce(producer, self.settings.trials_topic, f"{run_id}:{case.id}", value, headers, on_delivery)
            producer.poll(0)
        remaining = producer.flush(self.settings.delivery_timeout_s)
        if remaining or errors:
            raise DeliveryError(f"{len(errors) + remaining} of {len(jobs)} trial requests were not acknowledged"
                                + (f": {errors[0]}" if errors else ""))

    def _collect(self, reader: Any, run_id: str, jobs: list[tuple[Any, int, int]],
                 timeout_s: float) -> tuple[dict[tuple[str, int], dict[str, Any]], CollectStats]:
        expected = {f"{run_id}:{case.id}:{trial}": (case.id, trial, seed) for case, trial, seed in jobs}
        outcomes: dict[tuple[str, int], dict[str, Any]] = {}
        seen: set[str] = set()
        stats = CollectStats(expected=len(expected))
        deadline = time.monotonic() + timeout_s
        last_progress = time.monotonic()
        while len(seen) < len(expected):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            msg = reader.poll(min(0.5, remaining))
            if time.monotonic() - last_progress >= 10:
                self.log(f"Waiting for results: {len(seen)}/{len(expected)}")
                last_progress = time.monotonic()
            if msg is None or msg.error() is not None:
                continue
            headers = m.header_map(msg.headers())
            if headers.get(m.H_RUN_ID) != run_id:
                stats.other_runs_skipped += 1
                continue
            if msg.topic() == self.settings.dlq_topic:
                trial_id = headers.get(m.H_TRIAL_ID, "")
                if trial_id in expected and trial_id not in seen:
                    case_id, trial, seed = expected[trial_id]
                    attempts = headers.get(m.H_DLQ_ATTEMPTS, "?")
                    reason = (f"dead-lettered ({headers.get(m.H_DLQ_REASON, 'unknown')}) after {attempts} attempt(s): "
                              f"{headers.get(m.H_DLQ_ERROR, '')}")
                    outcomes[(case_id, trial)] = _error_outcome(trial, seed, reason)
                    seen.add(trial_id)
                    stats.dead_lettered += 1
                continue
            try:
                done = m.decode(m.TRIAL_COMPLETED, msg.value(), msg.headers())
            except m.MessageError as exc:
                stats.rejected += 1
                self.log(f"Rejected a result for run {run_id}: {exc}")
                continue
            trial_id = done["trial_id"]
            if trial_id not in expected:
                stats.rejected += 1
                continue
            if trial_id in seen:  # redelivered request or a retried write: first result wins
                stats.duplicates_dropped += 1
                continue
            seen.add(trial_id)
            stats.received += 1
            stats.per_worker[done["worker_id"]] += 1
            stats.agent_labels.add(done["agent_llm"])
            stats.judge_labels.add(done["judge"])
            case_id, trial, _ = expected[trial_id]
            outcomes[(case_id, trial)] = done["outcome"]
        for trial_id, (case_id, trial, seed) in expected.items():
            if trial_id not in seen:
                reason = f"no result within {timeout_s:g} s (timed out)"
                outcomes[(case_id, trial)] = _error_outcome(trial, seed, reason)
                stats.timed_out += 1
        return outcomes, stats


CASE_KEYS = ("id", "tags", "critical", "trials", "passed", "pass_rate", "status", "mean_judge_score", "judge_errors",
             "failures")


def publish_run_completed(settings: KafkaSettings, factory: ClientFactory, results: dict[str, Any], *,
                          transport: str, gate_passed: bool | None, gate_failures: list[str],
                          baseline: str | None, git_sha: str | None, run_id: str | None = None,
                          branch: str | None = None,
                          gate_metrics: list[dict[str, Any]] | None = None) -> tuple[int, int]:
    """Publish the run summary and gate verdict to evalh.runs, keyed by suite name. Returns (partition, offset)."""
    dist = results.get("distributed", {})
    payload = {
        "schema_version": m.SCHEMA_VERSION, "type": m.RUN_COMPLETED,
        "run_id": run_id or dist.get("run_id") or new_run_id(),
        "suite": results["suite"], "target": results["target"], "transport": transport,
        "agent_llm": results.get("agent_llm", ""), "judge": results["judge"],
        "trials": results["trials"], "seed": results["seed"], "git_sha": git_sha,
        "summary": {**results["summary"], "trial_errors": trial_errors(results)},
        "gate": {"evaluated": gate_passed is not None, "passed": gate_passed, "baseline": baseline,
                 "failures": gate_failures, "metrics": gate_metrics},
        "completed_at": m.now_iso(),
        # Optional (additive in v1): what the results sink needs to store the run without results.json.
        "branch": branch,
        "cases": [{k: c[k] for k in CASE_KEYS} for c in results["cases"]],
        # Dead-lettered and timed-out trials: no worker published a result for them, only the coordinator knows.
        "error_trials": [{"case_id": c["id"], "outcome": t} for c in results["cases"] for t in c["trial_results"]
                         if t["trace"].get("error")] if dist else [],
    }
    if dist:
        payload["distributed"] = dist
    producer = factory.producer(settings.producer_config(f"{settings.client_id}-runs"))
    try:
        try:
            value, headers = m.encode(m.RUN_COMPLETED, payload, producer_id="coordinator")
            return produce_and_wait(producer, settings.runs_topic, results["suite"], value, headers,
                                    settings.delivery_timeout_s)
        except MessageRefused:  # too large with thousands of lost trials: the run itself matters more
            del payload["error_trials"]
            value, headers = m.encode(m.RUN_COMPLETED, payload, producer_id="coordinator")
            return produce_and_wait(producer, settings.runs_topic, results["suite"], value, headers,
                                    settings.delivery_timeout_s)
    finally:
        producer.flush(5)
