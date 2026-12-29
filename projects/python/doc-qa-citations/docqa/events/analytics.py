# Author: Animesh Kumar Dubey

"""question.answered events: built after every POST /ask, aggregated by a small consumer
(``python -m docqa analytics``) into refusal rate, mean support and latency."""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from collections import OrderedDict
from typing import Any

from ..answer import AnswerResult
from ..outage import is_outage
from . import INGESTED, QUESTION_ANSWERED
from .codec import PoisonMessage, decode, headers_to_dict, new_event_id, utc_now
from .kafka import PARTITION_EOF, position_of

logger = logging.getLogger(__name__)


def question_hash(question: str) -> str:
    """SHA-256 of the lower cased, whitespace collapsed question, so repeats match.

    It is pseudonymous, not anonymous: a short question can be found again by hashing
    guesses, which is why the raw text stays out unless ANALYTICS_INCLUDE_QUESTION is on.
    """
    return hashlib.sha256(" ".join(question.lower().split()).encode("utf-8")).hexdigest()


def question_event(result: AnswerResult | dict[str, Any], latency_ms: float,
                   include_question: bool = False, cache_hit: bool | None = None
                   ) -> dict[str, Any]:
    """The question.answered payload, from an AnswerResult or its /ask JSON body (a
    cached answer exists only as the body)."""
    body = result.to_dict() if isinstance(result, AnswerResult) else result
    top = body["sources"][0] if body["sources"] else None
    payload: dict[str, Any] = {
        "event_id": new_event_id(),
        "occurred_at": utc_now(),
        "question_sha256": question_hash(body["question"]),
        "refused": body["refused"],
        "reason": body["reason"],
        "support": round(min(max(body["support"], 0.0), 1.0), 4),
        "citation_count": len(body["citations"]),
        "source_count": len(body["sources"]),
        "latency_ms": round(max(latency_ms, 0.0), 2),
        "generator": body["generator"],
        "top_source": None if top is None else {
            "doc_id": top["doc_id"],
            "page": top["page"],
            "chunk_id": top["chunk_id"],
            "fused_score": round(top["score"], 6),
            "bm25": top["bm25"],
            "vector": top["vector"],
            **({"fts": top["fts"]} if top.get("fts") else {}),
        },
    }
    # Optional fields (schema v1 allows unknown properties; readers ignore them).
    if body.get("mode"):
        payload["mode"] = body["mode"]
    if cache_hit is not None:
        payload["cache_hit"] = cache_hit
    if include_question:
        payload["question"] = body["question"]
    return payload


class AnalyticsAggregator:
    """Running totals over question.answered and document.ingested events.

    Delivery is at least once, so the same event can arrive twice (for example after a
    consumer restart); events are counted once per event_id (the last 100000 ids are
    remembered).
    """

    def __init__(self, remember: int = 100_000) -> None:
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._remember = remember
        self.questions = 0
        self.refused = 0
        self.support_sum = 0.0
        self.latency_sum = 0.0
        self.citations_sum = 0
        self.documents_ingested = 0
        self.chunks_ingested = 0
        self.duplicates = 0
        self.invalid = 0

    def _first_time(self, event_id: str) -> bool:
        if event_id in self._seen:
            self.duplicates += 1
            return False
        self._seen[event_id] = None
        if len(self._seen) > self._remember:
            self._seen.popitem(last=False)
        return True

    def add_question(self, payload: dict[str, Any]) -> None:
        if not self._first_time(payload["event_id"]):
            return
        self.questions += 1
        self.refused += int(payload["refused"])
        self.support_sum += payload["support"]
        self.latency_sum += payload["latency_ms"]
        self.citations_sum += payload["citation_count"]

    def add_ingested(self, payload: dict[str, Any]) -> None:
        if not self._first_time(payload["event_id"]):
            return
        if not payload["already_stored"]:
            self.documents_ingested += 1
            self.chunks_ingested += payload["chunks"]

    def summary(self) -> dict[str, Any]:
        n = self.questions
        return {
            "questions": n,
            "refused": self.refused,
            "refusal_rate": round(self.refused / n, 4) if n else None,
            "mean_support": round(self.support_sum / n, 4) if n else None,
            "mean_latency_ms": round(self.latency_sum / n, 2) if n else None,
            "mean_citations": round(self.citations_sum / n, 3) if n else None,
            "documents_ingested": self.documents_ingested,
            "chunks_ingested": self.chunks_ingested,
            "duplicates_skipped": self.duplicates,
            "invalid_events": self.invalid,
        }


class AnalyticsConsumer:
    """Reads question.answered (and document.ingested) and keeps an AnalyticsAggregator.

    It never commits offsets: every start reads the retained topics from the beginning
    and rebuilds the numbers, which is cheap at this size and keeps the logic simple. While
    the database is away it reads the same event again after a pause. It keeps polling, because
    a consumer that leaves its group for that long would read, and count, everything twice. An
    event the database refuses is counted as invalid.
    """

    def __init__(self, consumer: Any, questions_topic: str, ingested_topic: str | None = None,
                 out: Any = None, interval_s: float = 30.0, sink: Any = None) -> None:
        self.consumer = consumer
        # With DATABASE_URL: a PgStore; every question event is also written to the
        # question_events table (idempotent on event_id), read through question_daily.
        self.sink = sink
        self.stored = 0
        self.topics = [questions_topic] + ([ingested_topic] if ingested_topic else [])
        self.questions_topic = questions_topic
        self.aggregator = AnalyticsAggregator()
        self.out = out
        self.interval_s = interval_s
        self._stop = threading.Event()
        self._waits = 0  # since the database last answered

    def stop(self) -> None:
        self._stop.set()

    def handle(self, msg: Any) -> bool:
        """Count one record; False if the database is away and the record comes again."""
        event_type = headers_to_dict(msg.headers()).get("event-type")
        try:
            if msg.topic() == self.questions_topic:
                payload = decode(msg, QUESTION_ANSWERED).payload
                if self.sink is not None and not self._store(msg, payload):
                    return False
                self.aggregator.add_question(payload)
            elif event_type == INGESTED:
                self.aggregator.add_ingested(decode(msg, INGESTED).payload)
        except PoisonMessage as exc:
            self.aggregator.invalid += 1
            logger.warning("skipping invalid analytics record %s[%s]@%s: %s",
                           msg.topic(), msg.partition(), msg.offset(), exc)
        return True

    def _store(self, msg: Any, payload: dict[str, Any]) -> bool:
        try:
            self.stored += int(self.sink.record_question(payload))
        except Exception as exc:  # noqa: BLE001 - classified here
            if is_outage(exc):
                delay = min(0.5 * 2 ** self._waits, 30.0)
                self._waits = min(self._waits + 1, 10)
                logger.warning("the database is not available, trying again in %.1f s: %s",
                               delay, exc)
                self.consumer.seek(position_of(msg))
                self._stop.wait(delay)
                return False
            self.aggregator.invalid += 1
            logger.warning("event %s not stored: %s", payload["event_id"], exc)
        self._waits = 0
        return True

    def summary(self) -> dict[str, Any]:
        summary = self.aggregator.summary()
        if self.sink is not None:
            summary["stored_in_postgres"] = self.stored
        return summary

    def _emit(self) -> None:
        if self.out is not None:
            print(json.dumps(self.summary()), file=self.out, flush=True)

    def run(self, max_messages: int | None = None, idle_timeout_s: float | None = None) -> dict:
        self.consumer.subscribe(self.topics)
        handled = 0
        last_emit = last_record = time.monotonic()
        try:
            while not self._stop.is_set():
                msg = self.consumer.poll(0.5)
                now = time.monotonic()
                if now - last_emit >= self.interval_s:
                    self._emit()
                    last_emit = now
                if msg is None:
                    if idle_timeout_s is not None and now - last_record >= idle_timeout_s:
                        break
                    continue
                if msg.error() is not None:
                    if msg.error().code() != PARTITION_EOF:
                        logger.warning("analytics consumer error: %s", msg.error())
                    continue
                last_record = now
                if not self.handle(msg):
                    continue
                handled += 1
                if max_messages is not None and handled >= max_messages:
                    break
        finally:
            self.consumer.close()
        self._emit()
        return self.summary()
