# Author: Animesh Kumar Dubey

"""The Kafka consumer for ``ops.alert.fired`` (consumer group ``ops-agents``).

For every record:
  1. decode and validate it against the alert schema; a record that can never be processed
     (not JSON, wrong schema version, invalid alert, unknown scenario or service) goes to the dead
     letter topic at once;
  2. open (or dedupe) the incident in the database. An outage of PostgreSQL or Redis is waited out,
     however long it takes, and uses up no attempt. Another error is retried with exponential
     backoff up to ``KAFKA_MAX_ATTEMPTS``; then the record goes to the dead letter topic with the
     error in its headers;
  3. commit the offset only after the database write (or after the dead letter record was
     acknowledged), so a crash before that redelivers the record and ``alert_id`` idempotency
     makes the redelivery harmless;
  4. run the graph. A run that ends early (crash, shutdown, outage) stays in status ``running``;
     every worker looks for such runs all the time and resumes them (``IncidentService.recover``),
     one between two polls, so that new alerts do not wait until all of them are done.

``stop`` ends the loop: a run in progress stops at its next checkpoint, a wait ends at once, and a
record that was not finished is not committed.
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from ..coord.coordination import LockBusy
from ..engine.graph import RunInterrupted
from ..models import Alert
from ..outage import is_outage
from ..service import (
    RECOVER_EVERY_S,
    STALE_AFTER_S,
    IncidentService,
    UnknownScenario,
    UnknownService,
)
from ..store.base import ConflictError, StaleFenceError
from .bus import PoisonRecord, Publisher, Record, Schemas, decode

log = logging.getLogger("incident_agents.worker")

HEARTBEAT_EVERY_S = 5.0


class _Stopped(Exception):
    """The worker is shutting down while a record waits for a retry."""


class AlertWorker:
    def __init__(
        self,
        service: IncidentService,
        consumer: Any,
        dlt_publisher: Publisher,
        schemas: Schemas,
        *,
        sleep: Any = None,
        run_graph: bool = True,
        stale_after_s: float = STALE_AFTER_S,
        recover_every_s: float = RECOVER_EVERY_S,
    ) -> None:
        self.service = service
        self.settings = service.settings
        self.consumer = consumer
        self.dlt = dlt_publisher
        self.schemas = schemas
        self.stop = threading.Event()
        self.sleep = sleep or self.stop.wait
        self.run_graph = run_graph
        self.stale_after_s = stale_after_s
        self.recover_every_s = recover_every_s
        self.heartbeat_file: str | None = None
        self._last_beat = float("-inf")
        service.beat = self.beat
        self.counters = {
            "processed": 0,
            "deduplicated": 0,
            "dead_lettered": 0,
            "retries": 0,
            "runs": 0,
        }

    @property
    def topic(self) -> str:
        return self.settings.topic("alert.fired")

    @property
    def dlt_topic(self) -> str:
        return self.topic + ".dlt"

    def shutdown(self) -> None:
        """Safe to call from a signal handler."""
        self.stop.set()
        self.service.stop.set()

    def beat(self) -> None:
        """Touch the heartbeat file, at most every few seconds. Called by the poll loop, by every
        node and model call of a run and while waiting for a store, so a Kubernetes exec probe can
        tell a stuck worker from a quiet topic, a long run or an outage."""
        now = time.monotonic()
        if self.heartbeat_file and now - self._last_beat >= HEARTBEAT_EVERY_S:
            Path(self.heartbeat_file).touch()
            self._last_beat = now

    def poll_once(self, timeout: float = 1.0) -> bool:
        msg = self.consumer.poll(timeout)
        if msg is None:
            return False
        if msg.error():
            log.warning("consumer error: %s", msg.error())
            return False
        self.handle(msg)
        return True

    def run_forever(
        self, idle_exit_s: float | None = None, heartbeat_file: str | None = None
    ) -> None:
        """Poll until stopped (or idle for ``idle_exit_s``), with a round of recovery at the start
        and then every ``recover_every_s``. A round resumes one run; while there are more, the next
        round follows the next poll at once. ``heartbeat_file`` is described at ``beat``."""
        self.heartbeat_file = heartbeat_file
        idle_since = time.monotonic()
        next_recovery = float("-inf")
        while not self.stop.is_set():
            self.beat()
            recovered: list[str] = []
            if self.run_graph and time.monotonic() >= next_recovery:
                started = time.monotonic()
                recovered = self.service.recover(self.stale_after_s, limit=1)
                if recovered:
                    log.warning("resumed stale runs: %s", recovered)
                now = time.monotonic()
                next_recovery = now if recovered else now + self.recover_every_s
                idle_since += now - started  # recovery is work, not idle time
                if self.stop.is_set():
                    return
            if self.poll_once(0.0 if recovered else 1.0):
                idle_since = time.monotonic()
            elif (
                idle_exit_s is not None
                and not recovered
                and time.monotonic() - idle_since > idle_exit_s
            ):
                return

    # one record ----------------------------------------------------------------------------------

    def handle(self, msg: Any) -> None:
        try:
            result = self._open_incident(msg)
        except _Stopped:
            return  # not committed: the record comes again
        # the incident and run are in the database: now the offset may be committed
        self._commit(msg)
        if result is None:
            return
        self.counters["processed"] += 1
        if result["outcome"] != "opened":
            self.counters["deduplicated"] += 1
            return
        if self.run_graph:
            self._run(result["state"])

    def _open_incident(self, msg: Any) -> dict[str, Any] | None:
        """The result of ``handle_alert``, or None when the record went to the dead letter topic."""
        try:
            data = decode(self.schemas, msg.value(), msg.headers(), "alert.fired")
            alert = Alert.model_validate(data["alert"])
            self.service.check_alert(alert)
        except (PoisonRecord, ValidationError, UnknownScenario, UnknownService) as exc:
            self._dead_letter(msg, "poison", exc, attempts=1)
            return None
        attempts = waits = 0
        while True:
            try:
                return self.service.handle_alert(alert, run=False)
            except Exception as exc:  # noqa: BLE001 - classified here, then dead-lettered
                if is_outage(exc):
                    waits += 1
                else:
                    attempts += 1
                    if attempts >= self.settings.kafka_max_attempts:
                        self._dead_letter(msg, "retries_exhausted", exc, attempts)
                        return None
                self._back_off(attempts + waits, f"alert {alert.alert_id}", exc)

    def _back_off(self, failures: int, what: str, exc: BaseException) -> None:
        self.counters["retries"] += 1
        delay = (
            min(
                self.settings.kafka_retry_backoff_max_ms,
                self.settings.kafka_retry_backoff_ms * 2 ** min(failures - 1, 20),
            )
            / 1000
        )
        log.warning("%s failed (%s); retrying in %.2fs", what, exc, delay)
        self.beat()
        self.sleep(delay)
        if self.stop.is_set():
            raise _Stopped

    def _commit(self, msg: Any) -> None:
        try:
            self.consumer.commit(message=msg, asynchronous=False)
        except Exception as exc:  # noqa: BLE001 - e.g. the partition moved during a long wait
            log.warning(
                "offset %s not committed, the record will come again: %s", msg.offset(), exc
            )

    def _run(self, state: Any) -> None:
        """Drive the run. Whatever ends it early, the worker goes on: the run is in the database
        and recovery resumes it."""
        try:
            self.service.run_state(state)
            self.counters["runs"] += 1
        except (RunInterrupted, LockBusy, StaleFenceError, ConflictError) as exc:
            log.warning("run %s goes on elsewhere or later: %s", state.run_id, exc)
        except Exception:
            log.exception("run %s ended early and will be resumed", state.run_id)

    def _dead_letter(self, msg: Any, reason: str, exc: BaseException, attempts: int) -> None:
        """Returns once the broker has the record, however long that takes: only then may the
        offset be committed."""
        failures = 0
        while True:
            try:
                self._send_to_dlt(msg, reason, exc, attempts)
                return
            except Exception as error:  # noqa: BLE001 - the broker did not acknowledge it
                failures += 1
                self._back_off(failures, "writing to the dead letter topic", error)

    def _send_to_dlt(self, msg: Any, reason: str, exc: BaseException, attempts: int) -> None:
        headers = list(msg.headers() or [])
        headers += [
            ("dlt-reason", reason.encode()),
            ("error-type", type(exc).__name__.encode()),
            ("error-message", str(exc)[:500].encode(errors="replace")),
            ("attempts", str(attempts).encode()),
            ("original-topic", str(msg.topic()).encode()),
            ("original-partition", str(msg.partition()).encode()),
            ("original-offset", str(msg.offset()).encode()),
            ("consumer-group", self.settings.kafka_group.encode()),
            ("failed-at", datetime.now(UTC).isoformat().encode()),
        ]
        self.dlt.produce_raw(
            Record(self.dlt_topic, msg.key() or b"", msg.value() or b"", headers), wait=True
        )
        self.counters["dead_lettered"] += 1
        log.error(
            "record %s/%s@%s dead-lettered (%s): %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            reason,
            exc,
        )
