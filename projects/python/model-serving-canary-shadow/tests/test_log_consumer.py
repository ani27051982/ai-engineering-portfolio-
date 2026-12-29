# Author: Animesh Kumar Dubey

"""The prediction log consumer with a fake consumer, producer and Postgres log."""

from __future__ import annotations

import psycopg
import pytest

from app.comparison import PredictionRecord
from app.config import Settings
from app.events import PREDICTION_LOGGED
from app.events.codec import encode, headers_to_dict
from app.events.sink import prediction_payload
from app.log_consumer import LogWriterStopped, PredictionLogConsumer, backoff_ms
from app.outage import is_outage, is_rejection
from tests.kafka_fakes import PARTITION_EOF, FakeConsumer, FakeKafkaError, FakeMessage, FakeProducer

TOPIC, DLQ = "model-serving.predictions", "model-serving.predictions.dlq"


class FakeLog:
    """insert_rows like PostgresPredictionLog: unique on (window, request, version)."""

    def __init__(self, fail_times: int = 0, fail_with: Exception | None = None,
                 reject=lambda row: False) -> None:
        self.rows: dict[tuple, dict] = {}
        self.fail_times = fail_times
        self.fail_with = fail_with or psycopg.OperationalError("connection lost")
        self.reject = reject
        self.calls = 0

    def insert_rows(self, rows):
        self.calls += 1
        if self.fail_times:
            self.fail_times -= 1
            raise self.fail_with
        if any(self.reject(r) for r in rows):
            raise psycopg.errors.CheckViolation("violates check constraint")
        new = 0
        for r in rows:
            key = (r["window_id"], r["request_id"], r["version"])
            if key not in self.rows:
                self.rows[key] = r
                new += 1
        return new


def event_message(i: int, partition: int = 0, offset: int | None = None, **change) -> FakeMessage:
    rec = PredictionRecord(request_id=f"req-{i}", version="v1", role="served",
                           route="production", prediction=1, probability=0.8, latency_ms=0.5,
                           window_id="w1", model_name="m")
    out = encode(PREDICTION_LOGGED, TOPIC, f"req-{i}", prediction_payload(rec) | change)
    return FakeMessage(TOPIC, partition, i if offset is None else offset, out.key, out.value,
                       out.headers)


def make(messages, log=None, producer=None, **settings):
    settings = Settings(kafka_bootstrap_servers="fake:9092", retry_backoff_ms=1,
                        max_attempts=3, **settings)
    consumer = FakeConsumer(messages)
    producer = FakeProducer() if producer is None else producer
    log = log or FakeLog()
    worker = PredictionLogConsumer(settings, consumer, producer, log, sleep=lambda s: None,
                                   topic_partition=lambda t, p, o: (t, p, o))
    return worker, consumer, producer, log


def test_writes_then_commits_the_next_offset_per_partition():
    msgs = [event_message(i, partition=i % 2) for i in range(6)]
    worker, consumer, _, log = make(msgs)
    stats = worker.run(idle_timeout_s=0)
    assert (stats.consumed, stats.inserted, stats.duplicates) == (6, 6, 0)
    assert consumer.commits == [[(TOPIC, 0, 5), (TOPIC, 1, 6)]]
    assert len(log.rows) == 6 and consumer.closed


def test_redelivered_records_are_counted_as_duplicates():
    msgs = [event_message(1), event_message(2), event_message(1, offset=3)]
    worker, _, _, log = make(msgs)
    stats = worker.run(idle_timeout_s=0)
    assert (stats.inserted, stats.duplicates) == (2, 1)


def test_poison_goes_to_the_dead_letter_topic_with_its_origin():
    bad = FakeMessage(TOPIC, 2, 7, b"req-x", b"not json",
                      [("event-type", b"prediction.logged"), ("schema-version", b"1")])
    worker, consumer, producer, log = make([event_message(1), bad])
    stats = worker.run(idle_timeout_s=0)
    assert (stats.inserted, stats.poison, stats.dead_lettered) == (1, 1, 1)
    [dead] = producer.on(DLQ)
    h = headers_to_dict(dead.headers())
    assert dead.key() == b"req-x" and dead.value() == b"not json"
    assert h["dlq-reason"] == "poison" and h["dlq-error-type"] == "PoisonMessage"
    assert (h["dlq-original-topic"], h["dlq-original-partition"], h["dlq-original-offset"]) == (
        TOPIC, "2", "7")
    assert h["dlq-consumer-group"] == "model-serving-log-writer"
    assert h["event-type"] == "prediction.logged"  # original headers kept
    assert consumer.commits == [[(TOPIC, 0, 2), (TOPIC, 2, 8)]]


def test_transient_database_errors_are_retried_with_backoff():
    worker, consumer, _, log = make([event_message(1)], log=FakeLog(fail_times=2))
    stats = worker.run(idle_timeout_s=0)
    assert (stats.db_retries, stats.inserted, log.calls) == (2, 1, 3)
    assert len(consumer.commits) == 1
    assert [backoff_ms(a, 200, 5000) for a in (1, 2, 3, 6, 9)] == [200, 400, 800, 5000, 5000]


def test_an_outage_of_the_database_is_waited_out():
    worker, consumer, producer, log = make([event_message(1)], log=FakeLog(fail_times=50))
    stats = worker.run(idle_timeout_s=0)  # max_attempts is 3 here
    assert (stats.db_retries, stats.inserted) == (50, 1)
    assert len(consumer.commits) == 1 and producer.on(DLQ) == []


def test_a_shutdown_during_an_outage_ends_without_committing():
    worker, consumer, producer, _ = make([event_message(1)], log=FakeLog(fail_times=10**9))
    waits = []
    worker.sleep = lambda s: waits.append(s) or (len(waits) == 20 and worker.stop())
    with pytest.raises(LogWriterStopped, match="shutdown"):
        worker.run(idle_timeout_s=0)
    assert max(waits) <= 5.0 and waits[-1] >= 0.5  # growing pauses, no hot loop
    assert consumer.commits == [] and consumer.closed
    assert producer.on(DLQ) == []  # an outage is not the record's fault


def test_an_error_that_is_no_outage_stops_the_consumer_without_committing():
    log = FakeLog(fail_times=99, fail_with=RuntimeError("a bug"))
    worker, consumer, producer, _ = make([event_message(1)], log=log)
    with pytest.raises(LogWriterStopped, match="a bug"):
        worker.run(idle_timeout_s=0)
    assert log.calls == 3 and consumer.commits == [] and producer.on(DLQ) == []


class FlakyRowLog(FakeLog):
    """The connection is lost once, on the first insert of a single row."""

    lost = False

    def insert_rows(self, rows):
        if len(rows) == 1 and not self.lost:
            self.lost = True
            raise psycopg.OperationalError("connection lost")
        return super().insert_rows(rows)


def test_a_lost_connection_while_writing_row_by_row_is_retried():
    log = FlakyRowLog(reject=lambda row: row["request_id"] == "req-2")
    worker, consumer, producer, _ = make([event_message(i) for i in range(4)], log=log)
    stats = worker.run(idle_timeout_s=0)
    assert (stats.inserted, stats.rejected_by_database, stats.db_retries) == (3, 1, 1)
    assert len(producer.on(DLQ)) == 1 and len(consumer.commits) == 1


def test_what_counts_as_an_outage():
    from psycopg_pool import PoolTimeout

    for exc in (psycopg.OperationalError("gone"), PoolTimeout("none free"), ConnectionError(),
                psycopg.errors.QueryCanceled("timeout"),
                psycopg.errors.UndefinedColumn("migration not applied yet")):
        assert is_outage(exc) and not is_rejection(exc), exc
    for exc in (psycopg.DataError("NUL"), psycopg.errors.CheckViolation("bad"),
                "\ud800".encode, psycopg.errors.ProgramLimitExceeded("too large")):
        if callable(exc):  # half a surrogate pair
            with pytest.raises(UnicodeError) as caught:
                exc("utf-8")
            exc = caught.value
        assert is_rejection(exc) and not is_outage(exc), exc
    assert not is_outage(RuntimeError()) and not is_rejection(RuntimeError())


def test_a_record_too_large_for_the_dead_letter_topic_does_not_block_its_partition():
    big = FakeMessage(TOPIC, 0, 7, b"k", b"x" * 2000, [])
    worker, consumer, producer, _ = make([big, event_message(8)],
                                         producer=FakeProducer(max_bytes=1500))
    stats = worker.run(idle_timeout_s=0)
    assert (stats.dead_lettered, stats.inserted) == (1, 1)
    [dead] = producer.on(DLQ)
    h = headers_to_dict(dead.headers())
    assert dead.value() == b"" and h["dlq-value-omitted"] == "2000 bytes"
    assert (h["dlq-original-partition"], h["dlq-original-offset"]) == ("0", "7")
    assert consumer.commits == [[(TOPIC, 0, 9)]]


def test_records_of_the_previous_gateway_version_are_still_written():
    """There the request id was the caller's id."""
    worker, _, _, log = make([event_message(1)])
    worker.run(idle_timeout_s=0)
    [row] = log.rows.values()
    assert row["request_id"] == "req-1" and row["caller_id"] is None


def test_rows_the_database_rejects_are_dead_lettered_one_by_one():
    log = FakeLog(reject=lambda row: row["request_id"] == "req-2")
    worker, consumer, producer, _ = make([event_message(i) for i in range(4)], log=log)
    stats = worker.run(idle_timeout_s=0)
    assert (stats.inserted, stats.rejected_by_database) == (3, 1)
    [dead] = producer.on(DLQ)
    assert headers_to_dict(dead.headers())["dlq-reason"] == "rejected-by-database"
    assert len(consumer.commits) == 1


def test_no_commit_when_the_dead_letter_topic_is_unreachable():
    bad = FakeMessage(TOPIC, 0, 0, b"k", b"nope", [])
    worker, consumer, _, _ = make([bad], producer=FakeProducer(mode="down"),
                                  publish_timeout_s=0.2)
    with pytest.raises(LogWriterStopped):
        worker.run(idle_timeout_s=0)
    assert consumer.commits == []


def test_partition_eof_is_ignored_and_metrics_render():
    eof = FakeMessage(TOPIC, 0, 0, None, None, None, error=FakeKafkaError(PARTITION_EOF))
    worker, consumer, _, _ = make([eof, event_message(1)])
    stats = worker.run(idle_timeout_s=0)
    assert (stats.consumer_errors, stats.consumed) == (0, 1)
    text = worker.render_metrics()
    assert "log_consumer_inserted_total 1" in text and "log_consumer_lag" in text
