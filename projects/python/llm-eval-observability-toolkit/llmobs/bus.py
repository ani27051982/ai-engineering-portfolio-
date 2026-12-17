# Event transport. The outbox relay reads unpublished outbox rows in id order and publishes them;
# with KAFKA_BOOTSTRAP_SERVERS set it uses an idempotent Kafka producer (acks=all), otherwise an
# in-process bus that calls the handlers directly. The online-evals consumer (Kafka) commits each
# offset only after the evaluator results are in the store, retries a failing message with
# backoff and sends it to the dead-letter topic after 3 attempts.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections.abc import Callable
from typing import Any

from llmobs.store.base import OutboxEvent, Store

log = logging.getLogger("llmobs.bus")

MAX_ATTEMPTS = 3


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
    """Publisher without a broker: delivers to handlers synchronously, same retry and DLT rules."""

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

    def __init__(self, bootstrap: str, prefix: str, client_conf: dict[str, str] | None = None) -> None:
        from confluent_kafka import Producer

        self.topics = topic_names(prefix)
        conf = {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "client.id": f"{prefix}-relay",
            **(client_conf or {}),
        }
        self.producer = Producer(conf)
        self._failed: list[str] = []

    def publish(self, event: OutboxEvent) -> bool:
        def delivered(err: Any, msg: Any) -> None:
            if err is not None:
                self._failed.append(str(err))

        topic = self.topics.get(event.topic, event.topic)
        self.producer.produce(
            topic,
            key=event.key.encode(),
            value=json.dumps(event.payload).encode(),
            headers=[(k, v.encode()) for k, v in event.headers.items()],
            on_delivery=delivered,
        )
        self.producer.poll(0)
        return True

    def flush(self, timeout: float = 10.0) -> None:
        remaining = self.producer.flush(timeout)
        if remaining or self._failed:
            errors, self._failed = self._failed, []
            raise RuntimeError(f"{remaining} message(s) not delivered; errors: {errors[:3]}")

    def close(self) -> None:
        self.producer.flush(5)


class OutboxRelay:
    """Publishes outbox rows in order; marks them only after the broker acknowledged them."""

    def __init__(self, store: Store, publisher: Any, metrics: Any = None, batch: int = 200) -> None:
        self.store = store
        self.publisher = publisher
        self.metrics = metrics
        self.batch = batch
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def drain(self) -> int:
        """Publish everything pending; returns how many events went out."""
        total = 0
        with self._lock:  # one relay pass at a time keeps the order of the outbox
            while True:
                events = self.store.outbox_batch(self.batch)
                if not events:
                    break
                for event in events:
                    self.publisher.publish(event)
                self.publisher.flush()  # raises when the broker did not acknowledge: rows stay unpublished
                self.store.outbox_mark_published([e.id for e in events if e.id is not None])
                total += len(events)
            if self.metrics is not None:
                self.metrics.outbox_pending.set(self.store.outbox_pending())
        if total:
            log.info("outbox relayed", extra={"events": total})
        return total

    def start(self, interval_s: float = 0.5) -> None:
        def loop() -> None:
            while not self._stop.is_set():
                heartbeat()
                try:
                    self.drain()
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
        self.dlt = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all", **(client_conf or {})})
        self.handler = handler
        self.backoff_s = backoff_s
        self._sleep = sleep
        self._stop = threading.Event()
        self.processed = 0
        self.dead_lettered = 0

    def run(self, max_messages: int | None = None, idle_timeout_s: float | None = None) -> None:
        self.consumer.subscribe([self.topics["spans.v1"]])
        idle_since = time.monotonic()
        try:
            while not self._stop.is_set():
                heartbeat()
                msg = self.consumer.poll(0.5)
                if msg is None:
                    if idle_timeout_s is not None and time.monotonic() - idle_since > idle_timeout_s:
                        return
                    continue
                if msg.error():
                    log.warning("consumer error", extra={"error": str(msg.error())})
                    continue
                idle_since = time.monotonic()
                self._process(msg)
                # Commit after the results are stored (or the message is dead-lettered): at-least-once,
                # and the idempotent store makes a redelivery harmless.
                self.consumer.commit(message=msg, asynchronous=False)
                self.processed += 1
                if max_messages is not None and self.processed >= max_messages:
                    return
        finally:
            self.consumer.close()
            self.dlt.flush(5)

    def stop(self) -> None:
        self._stop.set()

    def _process(self, msg: Any) -> None:
        last_error = ""
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                payload = json.loads(msg.value())
                self.handler(payload)
                return
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                if isinstance(exc, json.JSONDecodeError):
                    break  # a poison message never gets better: straight to the DLT
                if attempt < MAX_ATTEMPTS:
                    delay = self.backoff_s * 2 ** (attempt - 1)
                    log.warning(
                        "evaluation failed, retrying", extra={"attempt": attempt, "retry_in_s": delay, "error": last_error}
                    )
                    self._sleep(delay)
        headers = list(msg.headers() or []) + [
            ("error", last_error[:500].encode()),
            ("attempts", str(MAX_ATTEMPTS).encode()),
            ("original-topic", msg.topic().encode()),
        ]
        self.dlt.produce(self.topics["dlt"], key=msg.key(), value=msg.value(), headers=headers)
        self.dlt.flush(10)
        self.dead_lettered += 1
        log.error(
            "message sent to the dead-letter topic", extra={"topic": msg.topic(), "offset": msg.offset(), "error": last_error}
        )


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
