# Event transport. The outbox relay reads unpublished outbox rows in id order and publishes them;
# with KAFKA_BOOTSTRAP_SERVERS set it uses an idempotent Kafka producer (acks=all), otherwise an
# in-process bus that calls the handlers directly. One relay publishes at a time, also across
# replicas, so the order of the outbox is the order on the topics. The online-evals consumer (Kafka)
# commits each offset only after the evaluator results are in the store, retries a failing message
# with backoff and sends it to the dead-letter topic after 3 attempts; a message that breaks its
# schema goes there at once, and an outage of the database is waited out.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import logging
import math
import os
import threading
import time
from collections import deque
from collections.abc import Callable
from typing import Any

from jsonschema import Draft202012Validator

from llmobs.store.base import OutboxEvent, Store, store_unavailable

log = logging.getLogger("llmobs.bus")

MAX_ATTEMPTS = 3
MAX_OUTAGE_WAIT_S = 30.0  # the longest pause between two tries while the database or the DLT is away
CLEANUP_INTERVAL_S = 3600.0
# Every message is delivered or given up before flush() returns (10 s), so nothing of a failed relay
# round is still on its way to the broker when the next round sends the same rows again.
DELIVERY_TIMEOUT_MS = 8000


class MessageRefused(Exception):
    """The broker or the client can never take this message (too large, not serialisable)."""


class DeliveryError(RuntimeError):
    """flush(): some messages were not acknowledged (try again) or were refused (never again)."""

    def __init__(self, unacknowledged: dict[int, str], refused: dict[int, str]) -> None:
        reasons = list((unacknowledged or refused).values())[:3]
        super().__init__(f"{len(unacknowledged)} message(s) not delivered, {len(refused)} refused: {reasons}")
        self.unacknowledged = unacknowledged
        self.refused = refused


def heartbeat() -> None:
    """Touch LLMOBS_HEARTBEAT_FILE (if set) so `llmobs healthcheck` can tell the loop is alive."""
    path = os.environ.get("LLMOBS_HEARTBEAT_FILE")
    if path:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "a"):
            os.utime(path)


def topic_names(prefix: str) -> dict[str, str]:
    return {"spans.v1": f"{prefix}.spans.v1", "alerts.v1": f"{prefix}.alerts.v1", "dlt": f"{prefix}.online-evals.dlt"}


class InProcessBus:
    """Publisher without a broker: delivers to handlers synchronously, same retry and DLT rules. When
    the store is away the error goes back to the relay, which keeps the event for its next pass."""

    def __init__(self, sleep: Callable[[float], None] = lambda s: None) -> None:
        self.handlers: dict[str, list[Callable[[dict[str, Any]], Any]]] = {}
        self.published: dict[str, list[dict[str, Any]]] = {}
        self.dead_letters: list[dict[str, Any]] = []
        self.keep_published = 1000
        self._sleep = sleep

    def subscribe(self, logical_topic: str, handler: Callable[[dict[str, Any]], Any]) -> None:
        self.handlers.setdefault(logical_topic, []).append(handler)

    def publish(self, event: OutboxEvent) -> bool:
        kept = self.published.setdefault(event.topic, [])
        kept.append(event.payload)
        del kept[: max(0, len(kept) - self.keep_published)]
        for handler in self.handlers.get(event.topic, []):
            for attempt in range(1, MAX_ATTEMPTS + 1):
                try:
                    handler(event.payload)
                    break
                except Exception as exc:
                    if store_unavailable(exc):
                        raise
                    if attempt == MAX_ATTEMPTS:
                        log.error(
                            "handler failed, message dead-lettered",
                            extra={"topic": event.topic, "key": event.key, "error": str(exc)},
                        )
                        self.dead_letters.append(
                            {
                                "topic": event.topic,
                                "key": event.key,
                                "payload": event.payload,
                                "error": str(exc),
                                "attempts": attempt,
                            }
                        )
                    else:
                        self._sleep(0.05 * 2 ** (attempt - 1))
        return True

    def flush(self, timeout: float = 10.0) -> None:
        pass

    def close(self) -> None:
        pass


class KafkaPublisher:
    """Idempotent producer: enable.idempotence, acks=all, so a retried send is written once."""

    def __init__(
        self, bootstrap: str, prefix: str, client_conf: dict[str, str] | None = None, compression: str = "none"
    ) -> None:
        from confluent_kafka import KafkaError, Producer

        self.topics = topic_names(prefix)
        conf = {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "message.timeout.ms": DELIVERY_TIMEOUT_MS,
            "compression.type": compression,
            "client.id": f"{prefix}-relay",
            **(client_conf or {}),
        }
        self.producer = Producer(conf)
        self._permanent = (KafkaError.MSG_SIZE_TOO_LARGE, KafkaError.RECORD_LIST_TOO_LARGE, KafkaError.INVALID_RECORD)
        self._waiting: dict[int, str] = {}  # outbox id -> why it is not acknowledged (yet)
        self._refused: dict[int, str] = {}

    def publish(self, event: OutboxEvent) -> bool:
        from confluent_kafka import KafkaException

        event_id = event.id or 0

        def delivered(err: Any, msg: Any) -> None:
            if err is None:
                self._waiting.pop(event_id, None)
            elif err.code() in self._permanent:
                self._waiting.pop(event_id, None)
                self._refused[event_id] = str(err)
            else:
                self._waiting[event_id] = str(err)

        topic = self.topics.get(event.topic, event.topic)
        try:
            # Compact and not escaped to ASCII: the size limit of a span is counted this way.
            value = json.dumps(event.payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
        except (TypeError, ValueError) as exc:
            raise MessageRefused(f"not serialisable: {exc}") from exc
        self._waiting[event_id] = "no answer from the broker"
        try:
            self.producer.produce(
                topic,
                key=event.key.encode(),
                value=value,
                headers=[(k, v.encode()) for k, v in event.headers.items()],
                on_delivery=delivered,
            )
        except KafkaException as exc:
            if exc.args and exc.args[0].code() in self._permanent:
                self._waiting.pop(event_id, None)
                raise MessageRefused(str(exc)) from exc
            raise
        self.producer.poll(0)
        return True

    def flush(self, timeout: float = 10.0) -> None:
        """Returns when every message is acknowledged; DeliveryError names the ones that are not."""
        self.producer.flush(timeout)
        waiting, self._waiting = self._waiting, {}
        refused, self._refused = self._refused, {}
        if waiting or refused:
            raise DeliveryError(waiting, refused)

    def close(self) -> None:
        self.producer.flush(5)


class OutboxRelay:
    """Publishes outbox rows in order; marks them only after the broker acknowledged them. An event the
    broker can never take is marked as failed and counted, so it does not stop the ones behind it."""

    def __init__(
        self, store: Store, publisher: Any, metrics: Any = None, batch: int = 200, retention_days: float = 0
    ) -> None:
        self.store = store
        self.publisher = publisher
        self.metrics = metrics
        self.batch = batch
        self.retention_days = retention_days  # 0: keep published rows for ever
        self._next_cleanup = 0.0
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def drain(self) -> int:
        """Publish everything pending; returns how many events went out. Raises when the broker or the
        store did not answer; the rows it did not mark are sent by the next pass."""
        total = 0
        with self._lock:  # one relay pass at a time keeps the order of the outbox
            while True:
                with self.store.relay_lock() as mine:  # and one replica at a time
                    events = self.store.outbox_batch(self.batch) if mine else []
                    if not events:
                        break
                    total += self._publish(events)
            if self.metrics is not None:
                self.metrics.outbox_pending.set(self.store.outbox_pending())
        if total:
            log.info("outbox relayed", extra={"events": total})
        return total

    def _publish(self, events: list[OutboxEvent]) -> int:
        sent: list[OutboxEvent] = []
        refused: dict[int, str] = {}
        unacknowledged: dict[int, str] = {}
        problem: Exception | None = None
        for event in events:
            try:
                self.publisher.publish(event)
                sent.append(event)
            except MessageRefused as exc:
                refused[event.id or 0] = str(exc)
            except Exception as exc:
                problem = exc
                break
        try:
            self.publisher.flush()
        except DeliveryError as exc:
            refused |= exc.refused
            unacknowledged = exc.unacknowledged
            if unacknowledged:
                problem = problem or exc
        except Exception as exc:
            unacknowledged = {e.id or 0: str(exc) for e in sent}
            problem = problem or exc
        # An acknowledged event behind an unacknowledged one with the same key is sent again after it,
        # so a consumer sees "firing" before "resolved" (it drops the copy by its id).
        blocked: set[tuple[str, str]] = set()
        done = []
        for event in sent:
            key = (event.topic, event.key)
            if event.id in unacknowledged:
                blocked.add(key)
            elif event.id is not None and event.id not in refused and key not in blocked:
                done.append(event.id)
        if done:
            self.store.outbox_mark_published(done)
        if refused:
            self.store.outbox_mark_failed(refused)
            log.error("outbox events refused for good, marked as failed", extra={"events": refused})
            if self.metrics is not None:
                self.metrics.outbox_failed.inc(len(refused))
        if problem is not None:
            raise problem
        return len(done)

    def cleanup(self) -> None:
        """Once an hour: delete rows that were published more than retention_days ago."""
        if not self.retention_days or time.monotonic() < self._next_cleanup:
            return
        self._next_cleanup = time.monotonic() + CLEANUP_INTERVAL_S
        deleted = self.store.outbox_cleanup(self.retention_days)
        if deleted:
            log.info("published outbox events deleted", extra={"events": deleted, "older_than_days": self.retention_days})

    def start(self, interval_s: float = 0.5) -> None:
        def loop() -> None:
            while not self._stop.is_set():
                heartbeat()
                try:
                    self.drain()
                    self.cleanup()
                except Exception as exc:  # broker or database down: keep the rows, try again later
                    log.warning("outbox relay pass failed, will retry", extra={"error": str(exc)})
                    self._stop.wait(min(10.0, interval_s * 4))
                self._stop.wait(interval_s)

        self._thread = threading.Thread(target=loop, name="llmobs-outbox-relay", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)


class OnlineEvalConsumer:
    """Kafka consumer group <prefix>.online-evals on <prefix>.spans.v1."""

    def __init__(
        self,
        bootstrap: str,
        prefix: str,
        handler: Callable[[dict[str, Any]], Any],
        client_conf: dict[str, str] | None = None,
        group: str | None = None,
        backoff_s: float = 0.2,
        sleep: Callable[[float], None] = time.sleep,
        message_schema: dict[str, Any] | None = None,
        compression: str = "none",
    ) -> None:
        from confluent_kafka import Consumer, Producer

        self.topics = topic_names(prefix)
        self.group = group or f"{prefix}.online-evals"
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": self.group,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "max.poll.interval.ms": 300000,
                **(client_conf or {}),
            }
        )
        self.dlt = Producer(
            {
                "bootstrap.servers": bootstrap,
                "enable.idempotence": True,
                "acks": "all",
                "message.timeout.ms": DELIVERY_TIMEOUT_MS,
                "message.max.bytes": 1_040_000,  # a dead letter is a full-size message plus its error headers
                "compression.type": compression,
                **(client_conf or {}),
            }
        )
        self.handler = handler
        self.schema = Draft202012Validator(message_schema) if message_schema else None
        self.backoff_s = backoff_s
        self._sleep = sleep
        self._stop = threading.Event()
        self._held: deque[Any] = deque()  # messages polled while waiting out an outage
        self.processed = 0
        self.dead_lettered = 0

    def run(self, max_messages: int | None = None, idle_timeout_s: float | None = None) -> None:
        from confluent_kafka import KafkaException

        self.consumer.subscribe([self.topics["spans.v1"]], on_assign=self._assigned)
        idle_since = time.monotonic()
        try:
            while not self._stop.is_set():
                heartbeat()
                msg = self._held.popleft() if self._held else self.consumer.poll(0.5)
                if msg is None:
                    if idle_timeout_s is not None and time.monotonic() - idle_since > idle_timeout_s:
                        return
                    continue
                if msg.error():
                    log.warning("consumer error", extra={"error": str(msg.error())})
                    continue
                if not self._process(msg):
                    return  # stopped while waiting: the offset is not committed, the message comes again
                idle_since = time.monotonic()
                # Commit after the results are stored (or the message is dead-lettered): at-least-once,
                # and the idempotent store makes a redelivery harmless.
                try:
                    self.consumer.commit(message=msg, asynchronous=False)
                except KafkaException as exc:  # the partition moved to another consumer, or the broker is away
                    log.warning("offset not committed, the message may come again", extra={"error": str(exc)})
                self.processed += 1
                if max_messages is not None and self.processed >= max_messages:
                    return
        finally:
            self.consumer.close()
            self.dlt.flush(5)

    def stop(self) -> None:
        self._stop.set()

    @staticmethod
    def _assigned(consumer: Any, partitions: list[Any]) -> None:
        """librdkafka remembers a pause (see _wait) even when the partition moved to another consumer in the
        meantime; without this it would stay paused for ever when it comes back."""
        consumer.assign(partitions)
        consumer.resume(partitions)

    def _process(self, msg: Any) -> bool:
        """True when the message is done and its offset may be committed; False when the consumer was
        stopped while it waited for the database or the dead-letter topic."""
        try:
            payload = json.loads(msg.value())
            if self.schema is not None:
                self.schema.validate(payload)
        except Exception as exc:  # not JSON or not a span.ingested message: retrying cannot fix it
            reason = getattr(exc, "message", None) or str(exc)
            return self._dead_letter(msg, f"{type(exc).__name__}: {reason}", 1)
        attempt, outage_wait = 0, self.backoff_s
        while True:
            try:
                self.handler(payload)
                return True
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
                if store_unavailable(exc):  # the span is fine: wait, without using up an attempt
                    log.warning("database unavailable, waiting", extra={"retry_in_s": outage_wait, "error": error})
                    if not self._wait(outage_wait):
                        return False
                    outage_wait = min(outage_wait * 2, MAX_OUTAGE_WAIT_S)
                    continue
                attempt += 1
                if attempt >= MAX_ATTEMPTS:
                    return self._dead_letter(msg, error, attempt)
                delay = self.backoff_s * 2 ** (attempt - 1)
                log.warning("evaluation failed, retrying", extra={"attempt": attempt, "retry_in_s": delay, "error": error})
                self._sleep(delay)

    def _wait(self, seconds: float) -> bool:
        """Wait without losing the group membership: the partitions are paused and the client is polled,
        so an outage may last longer than max.poll.interval.ms. False when the consumer was stopped."""
        for _ in range(math.ceil(seconds / 0.5)):
            if self._stop.is_set():
                return False
            heartbeat()
            self.consumer.pause(self.consumer.assignment())  # again each time: a rebalance adds partitions
            msg = self.consumer.poll(min(0.5, seconds))
            if msg is not None and not msg.error():
                self._held.append(msg)
        self.consumer.resume(self.consumer.assignment())
        return not self._stop.is_set()

    def _dead_letter(self, msg: Any, error: str, attempts: int) -> bool:
        """Write the message to the dead-letter topic; tried until it is there, because the offset is
        committed after it. False when the consumer was stopped first."""
        headers = list(msg.headers() or []) + [
            ("error", error[:500].encode("utf-8", "replace")),
            ("attempts", str(attempts).encode()),
            ("original-topic", msg.topic().encode()),
            ("original-partition", str(msg.partition()).encode()),
            ("original-offset", str(msg.offset()).encode()),
        ]
        value, wait = msg.value(), self.backoff_s
        while True:
            try:
                failure = self._produce_dead_letter(msg.key(), value, headers)
            except MessageRefused as exc:
                if value is None:
                    raise
                # Too large even for the DLT: keep the headers, which say where the original is.
                log.error("dead letter too large, written without its body", extra={"error": str(exc)})
                value = None
                continue
            if failure is None:
                break
            log.warning("dead letter not written, trying again", extra={"retry_in_s": wait, "error": failure})
            if not self._wait(wait):
                return False
            wait = min(wait * 2, MAX_OUTAGE_WAIT_S)
        self.dead_lettered += 1
        log.error(
            "message sent to the dead-letter topic",
            extra={"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(), "error": error[:500]},
        )
        return True

    def _produce_dead_letter(self, key: bytes | None, value: bytes | None, headers: list[tuple[str, bytes]]) -> str | None:
        """None when the broker acknowledged the record, else why it did not."""
        from confluent_kafka import KafkaError, KafkaException

        outcome: list[Any] = []

        def check(err: Any) -> str:
            if err.code() in (KafkaError.MSG_SIZE_TOO_LARGE, KafkaError.RECORD_LIST_TOO_LARGE):
                raise MessageRefused(str(err))
            return str(err)

        try:
            self.dlt.produce(
                self.topics["dlt"], key=key, value=value, headers=headers, on_delivery=lambda err, _msg: outcome.append(err)
            )
        except KafkaException as exc:
            return check(exc.args[0])
        except BufferError as exc:
            return str(exc)
        left = self.dlt.flush(10)
        if left or not outcome:
            return f"{left} record(s) not acknowledged"
        return None if outcome[0] is None else check(outcome[0])


def ensure_topics(
    bootstrap: str,
    prefix: str,
    client_conf: dict[str, str] | None = None,
    partitions: int = 3,
    replication: int = 1,
    create: bool = True,
) -> list[str]:
    """Create the project's topics (replication factor 1 locally); existing topics are left alone.

    create=False only checks that they exist (for brokers whose topics come from Terraform, such as
    Event Hubs) and raises LookupError naming the missing ones."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap, **(client_conf or {})})
    existing = set(admin.list_topics(timeout=10).topics)
    names = topic_names(prefix)
    # spans.v1 is keyed by trace_id and spread over partitions; alerts.v1 keeps one partition so
    # every consumer sees alert transitions in the order they happened.
    wanted = [
        NewTopic(names["spans.v1"], partitions, replication),
        NewTopic(names["alerts.v1"], 1, replication),
        NewTopic(names["dlt"], 1, replication),
    ]
    todo = [t for t in wanted if t.topic not in existing]
    if todo and not create:
        raise LookupError("missing topics: " + ", ".join(t.topic for t in todo))
    created = []
    if todo:
        for topic, future in admin.create_topics(todo).items():
            try:
                future.result(15)
                created.append(topic)
            except Exception as exc:
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise
    return created
