# Author: Animesh Kumar Dubey

"""The Kafka consumer for ``ops.alert.fired`` (consumer group ``ops-agents``).

For every record:
  1. decode and validate it against the alert schema; a record that can never be processed
     (not JSON, wrong schema version, invalid alert, unknown scenario) goes to the dead letter
     topic at once;
  2. open (or dedupe) the incident in the database, retrying transient errors with exponential
     backoff up to ``KAFKA_MAX_ATTEMPTS``; when the attempts are used up the record goes to the dead
     letter topic with the error in its headers;
  3. commit the offset only after the database write (or after the dead letter record was
     acknowledged), so a crash before that redelivers the record and ``alert_id`` idempotency
     makes the redelivery harmless;
  4. run the graph. A crash during the run leaves a run in status ``running``; the next worker to
     start resumes it from its latest checkpoint (``recover_stale_runs``).
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from ..models import Alert
from ..service import IncidentService, UnknownScenario
from .bus import PoisonRecord, Publisher, Record, Schemas, decode

log = logging.getLogger("incident_agents.worker")


class AlertWorker:
    def __init__(
        self,
        service: IncidentService,
        consumer: Any,
        dlt_publisher: Publisher,
        schemas: Schemas,
        *,
        sleep: Any = time.sleep,
        run_graph: bool = True,
    ) -> None:
        self.service = service
        self.settings = service.settings
        self.consumer = consumer
        self.dlt = dlt_publisher
        self.schemas = schemas
        self.sleep = sleep
        self.run_graph = run_graph
        self.stop = threading.Event()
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
        """Poll until stopped (or idle for ``idle_exit_s``). ``heartbeat_file`` is touched at most
        every 5 s, so a Kubernetes exec probe can tell a stuck loop from a quiet topic."""
        idle_since = time.monotonic()
        beat = 0.0
        while not self.stop.is_set():
            if heartbeat_file and time.monotonic() - beat >= 5:
                Path(heartbeat_file).touch()
                beat = time.monotonic()
            if self.poll_once(1.0):
                idle_since = time.monotonic()
            elif idle_exit_s is not None and time.monotonic() - idle_since > idle_exit_s:
                return

    # one record ----------------------------------------------------------------------------------

    def handle(self, msg: Any) -> None:
        try:
            data = decode(self.schemas, msg.value(), msg.headers(), "alert.fired")
            alert = Alert.model_validate(data["alert"])
            self.service.scenario(alert.scenario)
        except (PoisonRecord, ValidationError, UnknownScenario) as exc:
            self._dead_letter(msg, "poison", exc, attempts=1)
            self.consumer.commit(message=msg, asynchronous=False)
            return
        attempts = 0
        while True:
            attempts += 1
            try:
                result = self.service.handle_alert(alert, run=False)
                break
            except Exception as exc:  # noqa: BLE001 - classified by attempts, then dead-lettered
                if attempts >= self.settings.kafka_max_attempts:
                    self._dead_letter(msg, "retries_exhausted", exc, attempts)
                    self.consumer.commit(message=msg, asynchronous=False)
                    return
                self.counters["retries"] += 1
                delay = (
                    min(
                        self.settings.kafka_retry_backoff_max_ms,
                        self.settings.kafka_retry_backoff_ms * 2 ** (attempts - 1),
                    )
                    / 1000
                )
                log.warning(
                    "alert %s attempt %d failed (%s); retrying in %.2fs",
                    alert.alert_id,
                    attempts,
                    exc,
                    delay,
                )
                self.sleep(delay)
        # the incident and run are in the database: now the offset may be committed
        self.consumer.commit(message=msg, asynchronous=False)
        self.counters["processed"] += 1
        if result["outcome"] != "opened":
            self.counters["deduplicated"] += 1
            return
        if self.run_graph:
            self.service.run_state(result.pop("state"))
            self.counters["runs"] += 1

    def _dead_letter(self, msg: Any, reason: str, exc: BaseException, attempts: int) -> None:
        headers = list(msg.headers() or [])
        headers += [
            ("dlt-reason", reason.encode()),
            ("error-type", type(exc).__name__.encode()),
            ("error-message", str(exc)[:500].encode()),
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
