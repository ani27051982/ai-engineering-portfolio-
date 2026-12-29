# Author: Animesh Kumar Dubey

"""Worker: consumes trial.requested from evalh.trials (consumer group evalh-workers), runs the agent and
the scoring, and publishes trial.completed to evalh.results.

Delivery: at-least-once. The offset of a request is committed only after its result (or its dead letter)
has been acknowledged by the broker. A worker that dies between the two leaves the offset uncommitted,
the group hands the partition to another worker and the trial runs again; the coordinator drops the
second result by trial id. Within one process, a trial id seen again is not re-run.

A trial whose answer cannot be scored or sent (an odd shape, larger than a Kafka message) is dead-lettered:
running it again would end the same way and hold up every request behind it. Only a broker that does not
acknowledge ends the worker without a commit.
"""

from __future__ import annotations

import os
import socket
import sys
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from ..judge import Judge
from ..runner import execute_target, score_trial
from ..suite import Case
from ..targets import Target
from ..health import Heartbeat
from ..trace import Trace, storable
from . import messages as m
from .kafka_client import ClientFactory, DeliveryError, KafkaSettings, MessageRefused, produce_and_wait

TargetFactory = Callable[[str], tuple[Target, str]]


@dataclass
class WorkerStats:
    processed: int = 0
    dead_lettered: int = 0
    poison: int = 0
    expired: int = 0
    skipped_duplicates: int = 0
    retries: int = 0
    commit_failures: int = 0
    lag: int | None = None

    def line(self, worker_id: str) -> str:
        lag = "n/a" if self.lag is None else str(self.lag)
        return (f"worker {worker_id}: processed {self.processed}, dead-lettered {self.dead_lettered} "
                f"(poison {self.poison}), expired {self.expired}, duplicate requests skipped "
                f"{self.skipped_duplicates}, agent retries {self.retries}, commit failures "
                f"{self.commit_failures}, lag {lag}")


@dataclass
class WorkerOptions:
    max_attempts: int = 3            # agent calls per trial before it is dead-lettered
    backoff_s: float = 0.5           # first retry delay, doubled each retry
    # No new attempt after this many seconds. With the default timeouts a model call takes up to 80 s (60 s and
    # the pauses before its two retries), an attempt 6 of them and the judge 2: 100 + 480 + 160 s stays below
    # max.poll.interval.ms (900 s), after which the partition would go to another worker and the trial run twice.
    retry_window_s: float = 100.0
    poll_timeout_s: float = 0.5
    stats_interval_s: float = 30.0
    exit_when_idle_s: float | None = None
    max_messages: int | None = None  # stop after this many requests (tests)
    remember_trials: int = 10_000    # recently completed trial ids kept for in-process dedupe


def default_worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}"


class Worker:
    def __init__(self, settings: KafkaSettings, factory: ClientFactory, target_factory: TargetFactory,
                 judge: Judge, *, worker_id: str | None = None,
                 options: WorkerOptions | None = None, log: Callable[[str], None] | None = None,
                 sleep: Callable[[float], None] = time.sleep, heartbeat: Heartbeat | None = None):
        self.settings, self.factory = settings, factory
        self.target_factory, self.judge = target_factory, judge
        self.worker_id = worker_id or default_worker_id()
        self.opts = options or WorkerOptions()
        self.log = log or (lambda line: print(line, file=sys.stderr, flush=True))
        self.sleep = sleep
        self.heartbeat = heartbeat or Heartbeat(None)
        self.stats = WorkerStats()
        self.stop_event = threading.Event()
        self._targets: dict[str, tuple[Target, str]] = {}
        self._done: OrderedDict[str, None] = OrderedDict()
        client_id = f"{settings.client_id}-worker-{self.worker_id}"
        self.consumer = factory.consumer(settings.worker_consumer_config(client_id))
        self.producer = factory.producer(settings.producer_config(client_id))

    # ---- main loop ----
    def run(self) -> WorkerStats:
        self.consumer.subscribe([self.settings.trials_topic])
        last_msg = last_stats = time.monotonic()
        handled = 0
        try:
            while not self.stop_event.is_set():
                self.heartbeat.beat()
                msg = self.consumer.poll(self.opts.poll_timeout_s)
                now = time.monotonic()
                if now - last_stats >= self.opts.stats_interval_s:
                    self._update_lag()
                    self.log(self._stats_line())
                    last_stats = now
                if msg is None:
                    if self.opts.exit_when_idle_s is not None and now - last_msg >= self.opts.exit_when_idle_s:
                        break
                    continue
                if msg.error() is not None:
                    err = msg.error()
                    if getattr(err, "fatal", lambda: False)():
                        raise RuntimeError(f"fatal consumer error: {err}")
                    self.log(f"worker {self.worker_id}: consumer error {err}")
                    continue
                last_msg = now
                self.handle(msg)
                handled += 1
                if self.opts.max_messages is not None and handled >= self.opts.max_messages:
                    break
        finally:
            self.close()
        return self.stats

    def close(self) -> None:
        """Graceful shutdown: deliver anything queued, then leave the group (offsets are already committed)."""
        try:
            self.producer.flush(10)
        finally:
            self._update_lag()
            self.consumer.close()
            self.log(self._stats_line())

    def _stats_line(self) -> str:
        line = self.stats.line(self.worker_id)
        counts = getattr(self.judge, "counts", None)  # CachedJudge: this worker's judge cache hits and misses
        if counts is not None:
            line += f", judge cache hits {counts['hit']}, misses {counts['miss']}"
        return line

    # ---- one request ----
    def handle(self, msg: Any) -> None:
        try:
            req = m.decode(m.TRIAL_REQUESTED, msg.value(), msg.headers())
            case = Case.model_validate(req["case"])
            expired = _expired(req["expires_at"])
        except Exception as exc:  # poison: bad JSON, wrong schema or version, a case or a date that does not parse
            self.stats.poison += 1
            self._dead_letter(msg, "poison", f"{type(exc).__name__}: {exc}", attempts=0)
            return
        trial_id = req["trial_id"]
        if trial_id in self._done:
            self.stats.skipped_duplicates += 1
            self._commit(msg)
            return
        if expired:  # the coordinator has stopped waiting for this run
            self.stats.expired += 1
            self._commit(msg)
            return
        try:
            target, agent_label = self._target(req["target"])
        except Exception as exc:  # unknown target or missing provider key on this worker
            self._dead_letter(msg, "agent-failed", f"cannot build target {req['target']!r}: {exc}", attempts=0)
            self._remember(trial_id)
            return
        trace, attempts = self._run_with_retries(case, req["seed"], target, req["expires_at"])
        if trace.error:
            self._dead_letter(msg, "agent-failed", f"target error: {trace.error}", attempts)
            self._remember(trial_id)
            return
        try:
            outcome = score_trial(case, req["trial"], req["seed"], trace, self.judge)
            payload = {
                "schema_version": m.SCHEMA_VERSION, "type": m.TRIAL_COMPLETED,
                "run_id": req["run_id"], "trial_id": trial_id, "suite": req["suite"], "target": req["target"],
                "case_id": req["case_id"], "trial": req["trial"], "worker_id": self.worker_id, "attempts": attempts,
                "agent_llm": agent_label, "judge": self.judge.label,
                "outcome": outcome, "completed_at": m.now_iso(),
            }
            value, headers = m.encode(m.TRIAL_COMPLETED, payload, producer_id=self.worker_id)
            # Keyed by run id: every result of a run lands on one partition, in completion order.
            produce_and_wait(self.producer, self.settings.results_topic, req["run_id"], value, headers,
                             self.settings.delivery_timeout_s)
        except Exception as exc:
            if isinstance(exc, DeliveryError) and not isinstance(exc, MessageRefused):
                raise  # the broker does not answer: nothing is committed, the trial runs again
            self._dead_letter(msg, "agent-failed",
                              f"the result cannot be scored or sent: {type(exc).__name__}: {exc}", attempts)
            self._remember(trial_id)
            return
        self.stats.processed += 1
        self._remember(trial_id)
        self._commit(msg)

    def _run_with_retries(self, case: Case, seed: int, target: Target, expires_at: str) -> tuple[Trace, int]:
        delay, started = self.opts.backoff_s, time.monotonic()
        for attempt in range(1, self.opts.max_attempts + 1):
            trace = execute_target(case, seed, target)
            late = time.monotonic() - started + delay > self.opts.retry_window_s or _expired(expires_at)
            if not trace.error or attempt == self.opts.max_attempts or late:
                return trace, attempt
            self.stats.retries += 1
            self.sleep(delay)
            delay *= 2
        raise AssertionError("unreachable")

    def _dead_letter(self, msg: Any, reason: str, error: str, attempts: int) -> None:
        """Copy the original message (same key, value and headers) to the DLQ with the error in headers."""
        extra = {
            m.H_DLQ_REASON: reason,
            m.H_DLQ_ERROR: storable(error)[:1000],
            m.H_DLQ_ATTEMPTS: str(attempts),
            m.H_DLQ_TOPIC: str(msg.topic()),
            m.H_DLQ_PARTITION: str(msg.partition()),
            m.H_DLQ_OFFSET: str(msg.offset()),
            m.H_DLQ_WORKER: self.worker_id,
            m.H_DLQ_FAILED_AT: m.now_iso(),
        }
        headers = [(k, v) for k, v in (msg.headers() or []) if k not in extra] + \
                  [(k, v.encode("utf-8")) for k, v in extra.items()]
        key, value = msg.key(), msg.value() or b""
        key_s = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else (key or "")
        try:
            produce_and_wait(self.producer, self.settings.dlq_topic, key_s, value, headers,
                             self.settings.delivery_timeout_s)
        except MessageRefused:  # a request just under the size limit, over it with these headers
            headers = [(k, v) for k, v in headers if len(v or b"") <= 5000]  # one of its own can be the large part
            headers.append((m.H_DLQ_VALUE_DROPPED, str(len(value)).encode()))
            produce_and_wait(self.producer, self.settings.dlq_topic, key_s[:1000], b"", headers,
                             self.settings.delivery_timeout_s)
        self.stats.dead_lettered += 1
        self._commit(msg)

    def _commit(self, msg: Any) -> None:
        try:
            self.consumer.commit(message=msg, asynchronous=False)
        except Exception as exc:  # lost the partition in a rebalance: the new owner re-runs it, results dedupe
            self.stats.commit_failures += 1
            self.log(f"worker {self.worker_id}: commit failed for {msg.topic()}[{msg.partition()}]@{msg.offset()}: "
                     f"{exc}")

    def _remember(self, trial_id: str) -> None:
        self._done[trial_id] = None
        while len(self._done) > self.opts.remember_trials:
            self._done.popitem(last=False)

    def _target(self, name: str) -> tuple[Target, str]:
        if name not in self._targets:
            self._targets[name] = self.target_factory(name)
        return self._targets[name]

    def _update_lag(self) -> None:
        """Consumer lag over the assigned partitions: high watermark minus the next offset to read."""
        try:
            assigned = self.consumer.assignment()
            if not assigned:
                return
            total = 0
            for tp in self.consumer.position(assigned):
                _, high = self.consumer.get_watermark_offsets(tp, timeout=5, cached=False)
                if tp.offset >= 0:
                    total += max(0, high - tp.offset)
            self.stats.lag = total
        except Exception:  # metrics must never stop the worker
            pass


def _expired(expires_at: str) -> bool:
    ts = datetime.fromisoformat(expires_at)
    return (ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)) < datetime.now(timezone.utc)


def target_factory_from_env(env: Mapping[str, str]) -> TargetFactory:
    from ..wiring import build_target

    return lambda name: build_target(name, env)


__all__ = ["DeliveryError", "Worker", "WorkerOptions", "WorkerStats", "default_worker_id",
           "target_factory_from_env"]
