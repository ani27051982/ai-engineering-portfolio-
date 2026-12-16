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
from . import INGESTED, QUESTION_ANSWERED
from .codec import PoisonMessage, decode, headers_to_dict, new_event_id, utc_now
from .kafka import PARTITION_EOF

logger = logging.getLogger(__name__)


def question_hash(question: str) -> str:
    """SHA-256 of the lower cased, whitespace collapsed question, so repeats match.

    It is pseudonymous, not anonymous: a short question can be found again by hashing
    guesses, which is why the raw text stays out unless ANALYTICS_INCLUDE_QUESTION is on.
    """
    return hashlib.sha256(" ".join(question.lower().split()).encode("utf-8")).hexdigest()


def _rank_score(value: Any) -> dict | None:
    return None if value is None else {"rank": value.rank, "score": round(value.score, 4)}


def question_event(result: AnswerResult, latency_ms: float,
                   include_question: bool = False) -> dict[str, Any]:
    top = result.sources[0] if result.sources else None
    payload: dict[str, Any] = {
        "event_id": new_event_id(),
        "occurred_at": utc_now(),
        "question_sha256": question_hash(result.question),
        "refused": result.refused,
        "reason": result.reason,
        "support": round(min(max(result.support, 0.0), 1.0), 4),
        "citation_count": len(result.citations),
        "source_count": len(result.sources),
        "latency_ms": round(max(latency_ms, 0.0), 2),
        "generator": result.generator,
        "top_source": None if top is None else {
            "doc_id": top.chunk.doc_id,
            "page": top.chunk.page,
            "chunk_id": top.chunk.id,
            "fused_score": round(top.score, 6),
            "bm25": _rank_score(top.bm25),
            "vector": _rank_score(top.vector),
        },
    }
    if include_question:
        payload["question"] = result.question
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
    and rebuilds the numbers, which is cheap at this size and keeps the logic simple.
    """

    def __init__(self, consumer: Any, questions_topic: str, ingested_topic: str | None = None,
                 out: Any = None, interval_s: float = 30.0) -> None:
        self.consumer = consumer
        self.topics = [questions_topic] + ([ingested_topic] if ingested_topic else [])
        self.questions_topic = questions_topic
        self.aggregator = AnalyticsAggregator()
        self.out = out
        self.interval_s = interval_s
        self._stop = threading.Event()

    def stop(self) -> None:
        self._stop.set()

    def handle(self, msg: Any) -> None:
        event_type = headers_to_dict(msg.headers()).get("event-type")
        try:
            if msg.topic() == self.questions_topic:
                self.aggregator.add_question(decode(msg, QUESTION_ANSWERED).payload)
            elif event_type == INGESTED:
                self.aggregator.add_ingested(decode(msg, INGESTED).payload)
        except PoisonMessage as exc:
            self.aggregator.invalid += 1
            logger.warning("skipping invalid analytics record %s[%s]@%s: %s",
                           msg.topic(), msg.partition(), msg.offset(), exc)

    def _emit(self) -> None:
        if self.out is not None:
            print(json.dumps(self.aggregator.summary()), file=self.out, flush=True)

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
                self.handle(msg)
                handled += 1
                if max_messages is not None and handled >= max_messages:
                    break
        finally:
            self.consumer.close()
        self._emit()
        return self.aggregator.summary()
