# Author: Animesh Kumar Dubey

"""The ingestion worker: consumes document.uploaded, ingests, commits, reports.

For each record, in partition order:

1. decode and validate it (a record that is not JSON, has an unknown schema version,
   breaks its schema or whose key is not its document_id is a poison message: it goes
   to the dead-letter topic at once, because retrying cannot fix it);
2. read the upload from the blob store, parse, chunk, embed and write it to the store,
   retrying failures that may be transient (a missing blob on a shared volume, an
   embedding API error) with exponential backoff, up to max_attempts; content that can
   never be ingested (a corrupt, empty or too large file, a blob whose bytes no longer
   match its hash) is not retried;
3. publish document.ingested, or the original record to the dead-letter topic with the
   error in its headers, and wait for the broker's acknowledgement;
4. only then commit the record's offset (synchronously).

So delivery is at least once: if the process dies anywhere before step 4 the record is
delivered again. That is safe because a document's id is the SHA-256 of its bytes: a
second delivery finds the hash in the store and skips re-chunking and re-embedding, and
document.ingested is published again with ``already_stored`` true.

An outage of the database (unreachable, locked, restarting) is not the record's fault. The
worker rewinds to the record, waits with the same backoff and reads it again, for as long as
the outage lasts, and uses up no attempt. It keeps polling meanwhile, so it stays in its group.
A statement that runs into its time limit does use up an attempt: the text can be the cause.

Each attempt is written to the job's row before it starts. A record that takes the worker down
with it (killed for memory, or by the liveness probe) is therefore dead-lettered after
max_attempts deliveries instead of blocking its partition for good.

If step 3 fails (the broker is down) the worker stops without committing, rather than
moving past a record it could not account for; on restart it resumes from the last
committed offset. It also stops when another process re-embedded the corpus with other
embedder settings.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from typing import Any

from ..blobs import BlobCorrupt, BlobStore
from ..config import Settings
from ..ingest import IngestError
from ..outage import is_outage, is_slow_statement
from ..service import DocQA
from ..store import EmbedderMismatch, IngestResult, open_blob_store
from ..text import TEXT_VERSION, storable
from . import INGESTED, UPLOADED
from .codec import (
    DecodedEvent,
    OutgoingRecord,
    PoisonMessage,
    decode,
    encode,
    headers_to_dict,
    new_event_id,
    utc_now,
)
from .kafka import PARTITION_EOF, position_of
from .publishers import PublishError, SyncPublisher

logger = logging.getLogger(__name__)

NON_RETRIABLE: tuple[type[BaseException], ...] = (IngestError, BlobCorrupt)
HEARTBEAT_EVERY_S = 5.0
# While one record is being processed a thread keeps the heartbeat file fresh, but not for
# ever: a worker that is still busy after this long is taken for stuck. Shorter than
# max.poll.interval.ms, after which Kafka gives the partition to another worker.
RECORD_DEADLINE_S = 270.0
MAX_DLT_BYTES = 900_000  # value and headers; a broker takes 1 MB per record by default


class WorkerStopped(RuntimeError):
    """The worker could not go on; it stops without committing the record."""


class RecordAbandoned(RuntimeError):
    """The attempts of this record were all used up by workers that did not survive them."""


class _Superseded(Exception):
    """A redelivery of an upload that was ingested and has since been replaced or deleted."""


@dataclass
class WorkerStats:
    consumed: int = 0
    ingested: int = 0
    already_stored: int = 0
    superseded: int = 0
    retries: int = 0
    waits: int = 0
    dead_lettered: int = 0
    poison: int = 0
    committed: int = 0
    commit_failures: int = 0
    consumer_errors: int = 0
    lag: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def backoff_ms(attempt: int, base_ms: int, max_ms: int) -> int:
    """Delay before retry number ``attempt`` (1 based): base, 2 x base, 4 x base, capped."""
    return min(max_ms, base_ms * 2 ** (attempt - 1))


class IngestWorker:
    def __init__(self, settings: Settings, qa: DocQA, consumer: Any, producer: Any, *,
                 blobs: BlobStore | None = None,
                 sleep: Callable[[float], object] | None = None,
                 heartbeat_file: str | None = None) -> None:
        self.settings = settings
        self.qa = qa
        self.consumer = consumer
        self.publisher = SyncPublisher(producer, settings.publish_timeout_s)
        # Postgres rows when the store is Postgres, else the shared folder.
        self.blobs = blobs or open_blob_store(settings, qa.store)
        self.stats = WorkerStats()
        self._stop = threading.Event()
        # Backoff waits on the stop event, so SIGTERM ends a wait at once.
        self.sleep = sleep or self._stop.wait
        self._client = f"{settings.kafka_client_id}-worker"
        # Touched on every poll loop pass, and by a thread while a record is processed: a
        # Kubernetes exec probe checks its age.
        self.heartbeat_file = heartbeat_file
        self._last_beat = float("-inf")
        self._busy_since: float | None = None
        self._closed = threading.Event()
        # Records that an outage interrupted, by topic, partition and offset, and the attempts
        # each had used up (None when not even that could be read).
        self._interrupted: dict[tuple[str, int, int], int | None] = {}
        self._outage = 0  # waits since the database last answered

    def _heartbeat(self, now: float) -> None:
        if self.heartbeat_file is None or now - self._last_beat < HEARTBEAT_EVERY_S:
            return
        self._last_beat = now
        try:
            with open(self.heartbeat_file, "w", encoding="utf-8") as handle:
                handle.write(f"{time.time():.0f}\n")
        except OSError as exc:
            logger.warning("heartbeat file %s not written: %s", self.heartbeat_file, exc)

    def _beat_while_busy(self) -> None:
        while not self._closed.wait(HEARTBEAT_EVERY_S / 5):
            since, now = self._busy_since, time.monotonic()
            if since is not None and now - since < RECORD_DEADLINE_S:
                self._heartbeat(now)

    # lifecycle --------------------------------------------------------------------------

    def stop(self) -> None:
        """Ask the loop to finish the current record and exit (signal handlers call this)."""
        self._stop.set()

    def _on_assign(self, consumer: Any, partitions: list[Any]) -> None:
        logger.info("assigned %s", ", ".join(f"{p.topic}[{p.partition}]" for p in partitions))

    def _on_revoke(self, consumer: Any, partitions: list[Any]) -> None:
        # Offsets are committed synchronously after every record, so nothing is pending.
        self._interrupted.clear()
        logger.info("revoked %s", ", ".join(f"{p.topic}[{p.partition}]" for p in partitions))

    def run(self, max_messages: int | None = None, idle_timeout_s: float | None = None,
            stats_interval_s: float = 30.0) -> WorkerStats:
        self.consumer.subscribe([self.settings.topic_uploaded], on_assign=self._on_assign,
                                on_revoke=self._on_revoke)
        if self.heartbeat_file is not None:
            threading.Thread(target=self._beat_while_busy, name="heartbeat", daemon=True).start()
        handled = 0
        last_record = last_stats = time.monotonic()
        try:
            while not self._stop.is_set():
                msg = self.consumer.poll(1.0)
                now = time.monotonic()
                self._heartbeat(now)
                if now - last_stats >= stats_interval_s:
                    self.log_stats()
                    last_stats = now
                if msg is None:
                    if idle_timeout_s is not None and now - last_record >= idle_timeout_s:
                        break
                    continue
                err = msg.error()
                if err is not None:
                    if err.code() != PARTITION_EOF:
                        self.stats.consumer_errors += 1
                        logger.warning("consumer error: %s", err)
                        if err.fatal():
                            raise WorkerStopped(f"fatal consumer error: {err}")
                    continue
                self._busy_since = now
                try:
                    outcome = self.handle(msg)
                finally:
                    self._busy_since = None
                if outcome == "stopped":
                    break  # shutdown requested while retrying; the record was not committed
                if outcome == "waiting":
                    if idle_timeout_s is not None and now - last_record >= idle_timeout_s:
                        break
                    continue
                last_record = now
                handled += 1
                if max_messages is not None and handled >= max_messages:
                    break
        finally:
            self.close()
        return self.stats

    def close(self) -> None:
        """Log final stats and lag, flush the producer, then leave the group (close
        commits nothing: every processed record was already committed)."""
        self._closed.set()
        self.log_stats()
        try:
            self.publisher.close(5.0)
        finally:
            self.consumer.close()

    def log_stats(self) -> None:
        self.stats.lag = self.consumer_lag()
        logger.info("worker stats %s", json.dumps(self.stats.to_dict()))

    def consumer_lag(self) -> dict[str, int]:
        """Records not yet consumed, per assigned partition (high watermark - position)."""
        lag: dict[str, int] = {}
        try:
            partitions = self.consumer.assignment()
            positions = self.consumer.position(partitions) if partitions else []
            for tp in positions:
                low, high = self.consumer.get_watermark_offsets(tp, timeout=2.0, cached=False)
                position = tp.offset if tp.offset >= 0 else low
                lag[f"{tp.topic}[{tp.partition}]"] = max(0, high - position)
        except Exception as exc:  # noqa: BLE001 - lag is informational
            logger.debug("consumer lag unavailable: %s", exc)
        return lag

    # one record -------------------------------------------------------------------------

    def handle(self, msg: Any) -> str:
        """Process one record and commit it: "done". "waiting" when an outage of the database
        made it rewind to the record, "stopped" when a shutdown request interrupted the
        retries; in both cases the record stays uncommitted and is read again."""
        position = (msg.topic(), msg.partition(), msg.offset())
        if position not in self._interrupted:
            self.stats.consumed += 1
        used = self._interrupted.pop(position, None)
        try:
            event = decode(msg, UPLOADED, key_field="document_id")
        except PoisonMessage as exc:
            self.stats.poison += 1
            logger.error("poison record %s[%s]@%s: %s", *position, exc)
            self._dead_letter(msg, exc, attempts=1, reason="poison")
            self._commit(msg)
            return "done"

        payload = event.payload
        started = time.monotonic()
        attempt = used or 0
        while True:
            try:
                if used is None:  # first sight of this record in this process
                    attempt = used = self._attempts_so_far(event)
                    if attempt >= self.settings.max_attempts:
                        raise RecordAbandoned(f"{attempt} attempts ended without a result: the "
                                              "worker was killed or stopped during each of them")
                attempt += 1
                result = self._ingest(event, attempt)
                break
            except _Superseded:
                self.stats.superseded += 1
                self._commit(msg)
                return "done"
            except EmbedderMismatch as exc:
                self._give_back(event, attempt - 1)  # not the record's fault
                self.stop()
                raise WorkerStopped(str(exc)) from exc
            except RecordAbandoned as exc:
                failure, reason = exc, "max-attempts"
            except NON_RETRIABLE as exc:
                failure, reason = exc, "non-retriable"
            except Exception as exc:  # noqa: BLE001 - anything else may be transient
                if is_outage(exc) and (used is None or not is_slow_statement(exc)):
                    return self._wait_out(msg, None if used is None else attempt - 1, exc)
                failure, reason = exc, "max-attempts"
                if attempt < self.settings.max_attempts:
                    delay = backoff_ms(attempt, self.settings.retry_backoff_ms,
                                       self.settings.retry_backoff_max_ms)
                    self.stats.retries += 1
                    logger.warning("ingest of %s failed (attempt %d of %d), retrying in %d ms: %s",
                                   payload["document_id"], attempt, self.settings.max_attempts,
                                   delay, exc)
                    self.sleep(delay / 1000)
                    if self._stop.is_set():
                        return "stopped"
                    continue
            try:
                self._fail(msg, event, failure, attempt, reason=reason)
            except Exception as exc:  # noqa: BLE001
                if is_outage(exc):
                    return self._wait_out(msg, attempt - 1, exc)
                raise
            return "done"

        self._outage = 0
        doc = result.document
        if result.created:
            self.stats.ingested += 1
        else:
            self.stats.already_stored += 1
        record = encode(INGESTED, self.settings.topic_ingested, doc.id, {
            "event_id": new_event_id(),
            "occurred_at": utc_now(),
            "document_id": doc.id,
            "sha256": doc.sha256,
            "title": doc.title,
            "source": doc.source,
            "pages": doc.pages,
            "chunks": doc.chunks,
            "embedder": self.qa.embedder.name,
            "already_stored": not result.created,
            "replaced": result.replaced,
            "attempts": attempt,
            "duration_ms": round((time.monotonic() - started) * 1000, 2),
        }, correlation_id=event.correlation_id, producer=self._client)
        self._publish(record)
        self._commit(msg)
        return "done"

    def _attempts_so_far(self, event: DecodedEvent) -> int:
        """Attempts that earlier deliveries of this record began. An upload starts at 0."""
        document_id = event.payload["document_id"]
        if self._is_stored(document_id):
            return 0
        job = self.qa.store.get_job(document_id)
        if job is None or job.status == "failed":
            return 0
        if job.status == "ingested":
            if self.qa.store.get_document(document_id) is None:
                raise _Superseded
            return 0
        return job.attempts

    def _give_back(self, event: DecodedEvent, used: int) -> None:
        payload = event.payload
        try:
            self.qa.store.start_attempt(payload["document_id"], payload["sha256"],
                                        payload["filename"], used, event.correlation_id)
        except Exception as exc:  # noqa: BLE001 - costs the record one attempt, no more
            logger.warning("attempt of %s not given back: %s", payload["document_id"], exc)

    def _is_stored(self, document_id: str) -> bool:
        """Stored, and read with the current text rules: there is nothing left to do."""
        store = self.qa.store
        return (store.get_document(document_id) is not None
                and store.text_version(document_id) >= TEXT_VERSION)

    def _wait_out(self, msg: Any, used: int | None, error: BaseException) -> str:
        """Rewind to the record and wait; ``used`` is the attempts it had used up before."""
        self._outage += 1
        self.stats.waits += 1
        delay = backoff_ms(min(self._outage, 30), self.settings.retry_backoff_ms,
                           self.settings.retry_backoff_max_ms)
        logger.warning("the database is not available, reading %s[%s]@%s again in %d ms: %s",
                       msg.topic(), msg.partition(), msg.offset(), delay, error)
        self._interrupted[(msg.topic(), msg.partition(), msg.offset())] = used
        try:
            self.consumer.seek(position_of(msg))
        except Exception as exc:
            # Going on would read the next record and commit past this one.
            self.stop()
            raise WorkerStopped(f"could not rewind {msg.topic()}[{msg.partition()}]: {exc}"
                                ) from exc
        self.sleep(delay / 1000)
        return "waiting"

    def _ingest(self, event: DecodedEvent, attempt: int) -> IngestResult:
        payload = event.payload
        if not self._is_stored(payload["document_id"]):
            self.qa.store.start_attempt(payload["document_id"], payload["sha256"],
                                        payload["filename"], attempt, event.correlation_id)
        data = self.blobs.get(payload["sha256"])
        result = self.qa.ingest_bytes(data, payload["filename"])
        doc = result.document
        if doc.id != payload["document_id"]:
            raise IngestError(f"stored id {doc.id} does not match the event")
        if not result.created:
            # An earlier delivery may have died between its write and its revision bump.
            self.qa.corpus_changed()
        self.qa.store.finish_job(doc.id, doc.sha256, payload["filename"], "ingested", attempt,
                                 correlation_id=event.correlation_id)
        return result

    def _fail(self, msg: Any, event: DecodedEvent, exc: BaseException, attempts: int,
              reason: str) -> None:
        payload = event.payload
        logger.error("ingest of %s failed after %d attempt(s) (%s): %s",
                     payload["document_id"], attempts, reason, exc)
        try:
            self.qa.store.finish_job(payload["document_id"], payload["sha256"],
                                     payload["filename"], "failed", attempts,
                                     error=storable(f"{type(exc).__name__}: {exc}")[:1000],
                                     correlation_id=event.correlation_id)
        except Exception as error:  # noqa: BLE001
            if is_outage(error):
                raise  # wait: nobody would learn that the upload failed
            logger.exception("could not record the failed status")
        self._outage = 0
        self._dead_letter(msg, exc, attempts, reason)
        self._commit(msg)

    def _dead_letter(self, msg: Any, exc: BaseException, attempts: int, reason: str) -> None:
        """Copy the original key, value and headers to the dead-letter topic and add the
        error and the record's origin as headers, so it can be inspected and replayed."""
        original = [(k, v.encode() if isinstance(v, str) else v)
                    for k, v in (msg.headers() or [])]
        timestamp = msg.timestamp()[1] if hasattr(msg, "timestamp") else 0
        dlt = [
            ("dlt-reason", reason),
            ("dlt-error-type", type(exc).__name__),
            ("dlt-error-message", str(exc)[:1000]),
            ("dlt-attempts", str(attempts)),
            ("dlt-original-topic", msg.topic()),
            ("dlt-original-partition", str(msg.partition())),
            ("dlt-original-offset", str(msg.offset())),
            ("dlt-original-timestamp", str(timestamp)),
            ("dlt-consumer-group", self.settings.ingest_group_id),
            ("dlt-failed-at", utc_now()),
        ]
        added = [(k, v.encode("utf-8", errors="replace")) for k, v in dlt]
        key, value = msg.key() or b"", msg.value() or b""
        if len(key) + len(value) + sum(len(k) + len(v or b"") for k, v in original) \
                > MAX_DLT_BYTES:
            # With the added headers the broker would refuse it, and the partition would
            # wait for ever; the original stays readable at its offset.
            added.append(("dlt-value-omitted", f"{len(value)} bytes".encode()))
            key, value, original = key[:1000], b"", []
        record = OutgoingRecord(self.settings.topic_dead_letter, key, value, original + added)
        self._publish(record)
        self.stats.dead_lettered += 1

    def _publish(self, record: OutgoingRecord) -> None:
        try:
            self.publisher.publish(record)
        except PublishError as exc:
            # Not committing and not moving on: the record is delivered again after a
            # restart, when the broker is reachable.
            self.stop()
            raise WorkerStopped(f"could not publish to {record.topic}: {exc}") from exc

    def _commit(self, msg: Any) -> None:
        try:
            self.consumer.commit(message=msg, asynchronous=False)
            self.stats.committed += 1
        except Exception as exc:  # noqa: BLE001
            # Typically a rebalance took the partition away. The record is delivered
            # again to the new owner, and the content hash makes that harmless.
            self.stats.commit_failures += 1
            logger.warning("offset commit for %s[%s]@%s failed: %s", msg.topic(),
                           msg.partition(), msg.offset(), exc)


def describe_dead_letter(msg: Any) -> dict[str, Any]:
    """A dead-letter record as a dict (for logs, the demo script and tests)."""
    headers = headers_to_dict(msg.headers())
    return {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
            "key": (msg.key() or b"").decode("utf-8", errors="replace"), "headers": headers}
