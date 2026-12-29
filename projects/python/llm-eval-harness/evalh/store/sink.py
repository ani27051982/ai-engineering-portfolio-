# Author: Animesh Kumar Dubey

"""`evalh results-sink`: consumes trial.completed (evalh.results) and run.completed (evalh.runs) in the
consumer group evalh-results-sink and writes them to the Postgres results store.

Per batch (up to --batch-size messages, or what arrived within one poll interval):
  1. decode and validate every message; one that fails validation is counted as rejected and skipped;
  2. write the whole batch in ONE database transaction (trials ON CONFLICT (trial_id) DO NOTHING, the run
     completed at most once, case results and the gate verdict with it);
  3. only after the COMMIT, commit the Kafka offsets (the last message of each partition, synchronously).
A crash between 2 and 3 redelivers the batch and the inserts turn into no-ops: at-least-once delivery,
exactly-once effect in the tables.

While Postgres is away (unreachable, shutting down, out of connections) the sink waits and tries the same
batch again, 1 s to 30 s apart, with nothing committed and nothing lost; its heartbeat goes on, because a
restart would not bring the database back. After 15 minutes it ends (exit 5) without a commit all the same:
when the password or the host has changed, only a new start reads the new DATABASE_URL.

A record that Postgres can never hold is another matter: when a batch is refused, its records are written one
by one and the bad one is counted as rejected. Any other database error (a missing table) stops the sink
without a commit (exit 5).
"""

from __future__ import annotations

import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import psycopg

from ..distributed import messages as m
from ..distributed.kafka_client import ClientFactory, KafkaSettings
from ..health import Heartbeat
from .results_store import ResultsStore, SaveCounts

SINK_GROUP = "evalh-results-sink"
OUTAGE_WAIT_S = (1.0, 30.0)  # first and longest pause while the database is away
OUTAGE_LIMIT_S = 900.0        # then the sink ends, so that a new start reads its settings again


def _is_refusal(exc: BaseException) -> bool:
    """The record is at fault: Postgres is there and will refuse it every time."""
    if isinstance(exc, psycopg.Error):
        # psycopg files 54, program limit exceeded (a value too long for an index), under OperationalError.
        return isinstance(exc, (psycopg.DataError, psycopg.IntegrityError)) or (exc.sqlstate or "").startswith("54")
    return isinstance(exc, (ValueError, TypeError, LookupError, AttributeError, RecursionError))


def _is_outage(exc: BaseException) -> bool:
    return isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)) and not _is_refusal(exc)


@dataclass
class SinkStats:
    batches: int = 0
    messages: int = 0
    rejected: int = 0
    ignored: int = 0
    commit_failures: int = 0
    lag: int | None = None

    def line(self, saved: SaveCounts) -> str:
        lag = "n/a" if self.lag is None else str(self.lag)
        return (f"results-sink: {self.messages} message(s) in {self.batches} batch(es); trials inserted "
                f"{saved.trials_inserted}, duplicate {saved.trials_duplicate}; runs completed {saved.runs_completed}, "
                f"duplicate {saved.runs_already_completed}; rejected {self.rejected}; commit failures "
                f"{self.commit_failures}; lag {lag}")


class ResultsSink:
    def __init__(self, settings: KafkaSettings, factory: ClientFactory, store: ResultsStore, *,
                 group_id: str = SINK_GROUP, batch_size: int = 200, poll_timeout_s: float = 0.5,
                 exit_when_idle_s: float | None = None, stats_interval_s: float = 30.0,
                 log: Callable[[str], None] | None = None, heartbeat: Heartbeat | None = None):
        self.settings, self.store = settings, store
        self.batch_size, self.poll_timeout_s = max(1, batch_size), poll_timeout_s
        self.exit_when_idle_s, self.stats_interval_s = exit_when_idle_s, stats_interval_s
        self.log = log or (lambda line: print(line, file=sys.stderr, flush=True))
        self.heartbeat = heartbeat or Heartbeat(None)
        self.stats, self.saved = SinkStats(), SaveCounts()
        self.stop_event = threading.Event()
        self.topics = [settings.results_topic, settings.runs_topic]
        self.consumer = factory.consumer({
            **settings.connection_config(),
            "client.id": f"{settings.client_id}-results-sink",
            "group.id": group_id,
            "enable.auto.commit": False,         # offsets are committed after the database COMMIT
            "auto.offset.reset": "earliest",     # a new group starts from the oldest retained result
            "partition.assignment.strategy": "cooperative-sticky",
        })

    def run(self) -> SinkStats:
        self.consumer.subscribe(self.topics)
        last_msg = last_stats = time.monotonic()
        try:
            while not self.stop_event.is_set():
                self.heartbeat.beat()
                batch = self._next_batch()
                now = time.monotonic()
                if now - last_stats >= self.stats_interval_s:
                    self._update_lag()
                    self.log(self.stats.line(self.saved))
                    last_stats = now
                if not batch:
                    if self.exit_when_idle_s is not None and now - last_msg >= self.exit_when_idle_s:
                        break
                    continue
                self.process(batch)
                last_msg = time.monotonic()  # after the write: it may have waited for the database
        finally:
            self.close()
        return self.stats

    def close(self) -> None:
        self._update_lag()
        self.consumer.close()
        self.log(self.stats.line(self.saved))

    def _next_batch(self) -> list[Any]:
        batch: list[Any] = []
        msg = self.consumer.poll(self.poll_timeout_s)
        while msg is not None:
            if msg.error() is None:
                batch.append(msg)
            else:
                err = msg.error()
                if getattr(err, "fatal", lambda: False)():
                    raise RuntimeError(f"fatal consumer error: {err}")
                self.log(f"results-sink: consumer error {err}")
            if len(batch) >= self.batch_size:
                break
            msg = self.consumer.poll(0)
        return batch

    def process(self, batch: list[Any]) -> SaveCounts:
        items: list[tuple[str, dict[str, Any]]] = []
        for msg in batch:
            expected = m.TRIAL_COMPLETED if msg.topic() == self.settings.results_topic else m.RUN_COMPLETED
            try:
                items.append((expected, m.decode(expected, msg.value(), msg.headers())))
            except m.MessageError as exc:
                self.stats.rejected += 1
                self.log(f"results-sink: rejected {msg.topic()}[{msg.partition()}]@{msg.offset()}: {exc}")
        # Raises on any other database error: nothing below runs, so no offset is committed.
        counts = self._write(items) if items else SaveCounts()
        if counts is None:  # told to stop while the database was away: the next sink reads the batch again
            return SaveCounts()
        self.saved.add(counts)
        self.stats.batches += 1
        self.stats.messages += len(batch)
        last: dict[tuple[str, int], Any] = {}
        for msg in batch:
            last[(msg.topic(), msg.partition())] = msg
        for msg in last.values():
            try:
                self.consumer.commit(message=msg, asynchronous=False)
            except Exception as exc:  # lost the partition in a rebalance: the new owner re-reads, inserts dedupe
                self.stats.commit_failures += 1
                self.log(f"results-sink: commit failed for {msg.topic()}[{msg.partition()}]@{msg.offset()}: {exc}")
        return counts

    def _write(self, items: list[tuple[str, dict[str, Any]]]) -> SaveCounts | None:
        """The batch in one transaction, waiting out an outage of up to OUTAGE_LIMIT_S.
        None when the sink was stopped meanwhile."""
        (delay, longest), started = OUTAGE_WAIT_S, time.monotonic()
        while True:
            try:
                try:
                    return self.store.apply_messages(items)
                except Exception as exc:
                    if not _is_refusal(exc):
                        raise
                return self._write_one_by_one(items)
            except Exception as exc:
                if not _is_outage(exc) or time.monotonic() - started >= OUTAGE_LIMIT_S:
                    raise
                self.log(f"results-sink: database unavailable, trying again in {delay:g} s: {str(exc).strip()}")
            if self._pause(delay):
                return None
            delay = min(delay * 2, longest)

    def _write_one_by_one(self, items: list[tuple[str, dict[str, Any]]]) -> SaveCounts:
        """After a refused batch. Records written before an outage are no-ops when they come again."""
        counts, refused = SaveCounts(), []
        for msg_type, payload in items:
            try:
                counts.add(self.store.apply_messages([(msg_type, payload)]))
            except Exception as exc:
                if not _is_refusal(exc):
                    raise
                refused.append(f"{msg_type} {payload.get('trial_id') or payload.get('run_id')}: "
                               f"{type(exc).__name__}: {str(exc).strip()}")
        self.stats.rejected += len(refused)
        for line in refused:
            self.log(f"results-sink: rejected, Postgres cannot hold it: {line}")
        return counts

    def _pause(self, seconds: float) -> bool:
        """Wait with the heartbeat going; True when the sink was told to stop."""
        deadline = time.monotonic() + seconds
        while (left := deadline - time.monotonic()) > 0:
            self.heartbeat.beat()
            if self.stop_event.wait(min(left, 5.0)):
                return True
        return self.stop_event.is_set()

    def _update_lag(self) -> None:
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
        except Exception:  # metrics must never stop the sink
            pass
