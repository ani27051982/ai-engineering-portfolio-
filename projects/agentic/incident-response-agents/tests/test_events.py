# Tests for the event bus and worker: schemas, poison records, redelivery,
# retries and the dead letter topic.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import time

import psycopg
import psycopg_pool
import pytest
import redis

from incident_agents.events import worker as worker_mod
from incident_agents.events.bus import (
    MemoryBus,
    MemoryConsumer,
    PoisonRecord,
    Record,
    SchemaError,
    consumer_config,
    decode,
    header,
)
from incident_agents.events.worker import AlertWorker
from incident_agents.llm.standin import StandInModel
from incident_agents.models import Alert
from incident_agents.service import IncidentService

from .conftest import make_settings

S05 = "s05-memory-leak-recommendations"


def _alert(**kw) -> Alert:
    return Alert(
        service="recommendations",
        signal="memory_utilization",
        summary="recommendations memory above 85%",
        scenario=S05,
        **kw,
    )


def _worker(platform, service=None, sleep=None):
    bus: MemoryBus = platform.publisher
    consumer = MemoryConsumer(bus, platform.settings.topic("alert.fired"))
    worker = AlertWorker(
        service or IncidentService(platform),
        consumer,
        bus,
        platform.schemas,
        sleep=sleep or (lambda s: None),
    )
    return worker, consumer, bus


def test_published_events_follow_the_schemas_and_carry_headers(platform):
    bus: MemoryBus = platform.publisher
    bus.publish(
        "alert.fired",
        "recommendations",
        {"alert": _alert().model_dump(mode="json")},
        correlation_id="corr-1",
    )
    rec = bus.records("alert.fired")[0]
    assert rec.topic == "ops.alert.fired" and rec.key == b"recommendations"
    assert header(rec.headers, "event-type") == "alert.fired"
    assert header(rec.headers, "schema-version") == "1"
    assert header(rec.headers, "correlation-id") == "corr-1"
    with pytest.raises(SchemaError):
        bus.publish("incident.updated", "i", {"incident_id": "i"})  # run_id, status missing


def test_decode_rejects_poison(schemas):
    with pytest.raises(PoisonRecord, match="not JSON"):
        decode(schemas, b"{nope", [], "alert.fired")
    with pytest.raises(PoisonRecord, match="schema-version"):
        decode(schemas, b"{}", [("schema-version", b"7")], "alert.fired")
    with pytest.raises(PoisonRecord):
        decode(schemas, json.dumps({"event_type": "alert.fired"}).encode(), [], "alert.fired")


def test_worker_opens_the_incident_commits_then_runs(platform):
    worker, consumer, bus = _worker(platform)
    bus.publish("alert.fired", "recommendations", {"alert": _alert().model_dump(mode="json")})
    assert worker.poll_once(0) is True
    assert consumer.committed == 1
    assert worker.counters["processed"] == 1 and worker.counters["runs"] == 1
    statuses = [v["status"] for v in bus.values("incident.updated")]
    assert statuses[0] == "running" and statuses[-1] == "mitigated"
    assert worker.poll_once(0) is False


def test_redelivery_after_a_crash_is_harmless(platform):
    worker, consumer, bus = _worker(platform)
    payload = {"alert": _alert(alert_id="alt-fixed-1").model_dump(mode="json")}
    bus.publish("alert.fired", "recommendations", payload)
    worker.poll_once(0)
    consumer.committed = 0  # pretend the commit was lost
    consumer.rewind_to_committed()
    worker.poll_once(0)
    assert worker.counters["deduplicated"] == 1
    assert len(platform.store.list_incidents()) == 1


def test_poison_records_go_to_the_dead_letter_topic(platform):
    worker, consumer, bus = _worker(platform)
    topic = platform.settings.topic("alert.fired")
    bus.produce_raw(Record(topic, b"x", b"not json", [("event-type", b"alert.fired")]))
    bad = {
        "event_id": "e" * 10,
        "event_type": "alert.fired",
        "occurred_at": "2026-01-01T00:00:00Z",
        "alert": {**_alert().model_dump(mode="json"), "scenario": "no-such-scenario"},
    }
    bus.produce_raw(Record(topic, b"x", json.dumps(bad).encode(), []))
    worker.poll_once(0)
    worker.poll_once(0)
    dlt = bus.records(topic + ".dlt")
    assert len(dlt) == 2 and consumer.committed == 2
    first = dict((k, v.decode()) for k, v in dlt[0].headers)
    assert first["dlt-reason"] == "poison" and first["error-type"] == "PoisonRecord"
    assert first["original-topic"] == topic and first["original-offset"] == "0"
    assert first["consumer-group"] == "ops-agents" and first["event-type"] == "alert.fired"
    assert dict(dlt[1].headers)["error-type"] == b"UnknownScenario"


class Flaky(IncidentService):
    def __init__(self, platform, failures, error=ConnectionError("database unavailable")):
        super().__init__(platform)
        self.failures = failures
        self.error = error

    def handle_alert(self, alert, **kw):
        if self.failures:
            self.failures -= 1
            raise self.error
        return super().handle_alert(alert, **kw)


def test_transient_failures_are_retried_with_backoff(platform):
    delays: list[float] = []
    worker, consumer, bus = _worker(platform, Flaky(platform, 2), delays.append)
    bus.publish("alert.fired", "recommendations", {"alert": _alert().model_dump(mode="json")})
    worker.poll_once(0)
    assert worker.counters["retries"] == 2 and delays == [0.2, 0.4]
    assert worker.counters["processed"] == 1 and consumer.committed == 1


def test_persistent_failures_end_in_the_dead_letter_topic(platform):
    broken = Flaky(platform, 99, RuntimeError("a bug"))
    worker, consumer, bus = _worker(platform, broken)
    bus.publish("alert.fired", "recommendations", {"alert": _alert().model_dump(mode="json")})
    worker.poll_once(0)
    dlt = bus.records(platform.settings.topic("alert.fired") + ".dlt")
    headers = {k: v.decode() for k, v in dlt[0].headers}
    assert headers["dlt-reason"] == "retries_exhausted" and headers["attempts"] == "3"
    assert headers["error-type"] == "RuntimeError"
    assert consumer.committed == 1 and platform.store.list_incidents() == []


def test_run_forever_touches_the_heartbeat_and_exits_when_idle(platform, tmp_path):
    worker, _, bus = _worker(platform)
    bus.publish("alert.fired", "recommendations", {"alert": _alert().model_dump(mode="json")})
    beat = tmp_path / "heartbeat"
    worker.run_forever(idle_exit_s=0.0, heartbeat_file=str(beat))
    assert beat.exists() and worker.counters["runs"] == 1


# records and outages that must not stop the worker ----------------------------------------------


def _raw_alert(platform, alert_json: str, headers=()):
    topic = platform.settings.topic("alert.fired")
    value = (
        '{"event_id": "evt-000001", "event_type": "alert.fired", '
        f'"occurred_at": "2026-01-01T00:00:00Z", "alert": {alert_json}}}'
    )
    platform.publisher.produce_raw(Record(topic, b"x", value.encode(), list(headers)))


GOOD = '"signal": "error_rate", "scenario": "s05-memory-leak-recommendations"'


@pytest.mark.parametrize(
    "alert_json,headers",
    [
        (f'{{"alert_id": "alt-1", "service": "billing", "summary": "x", {GOOD}}}', []),
        (f'{{"alert_id": "alt-1", "service": "search", "summary": "a\\u0000b", {GOOD}}}', []),
        (f'{{"alert_id": "alt-1", "service": "search", "summary": "a\\ud800", {GOOD}}}', []),
        (
            f'{{"alert_id": "alt-1", "service": "search", "summary": "x", "value": NaN, {GOOD}}}',
            [],
        ),
        (
            f'{{"alert_id": "alt-1", "service": "search", "summary": "x", '
            f'"value": {"9" * 5000}, {GOOD}}}',
            [],
        ),
        ("[" * 200_000, []),
        ("{}", [("schema-version", b"\xff\xfe")]),
    ],
    ids=["service", "nul", "surrogate", "nan", "long number", "nesting", "header bytes"],
)
def test_a_record_that_can_never_be_handled_is_poison(platform, alert_json, headers):
    worker, consumer, bus = _worker(platform)
    IncidentService(platform).handle_alert(  # an open incident to compare the alert with
        IncidentService(platform).alert_for(platform.scenarios["s11-upstream-payment-provider"])
    )
    _raw_alert(platform, alert_json, headers)
    assert worker.poll_once(0) is True
    dlt = bus.records(platform.settings.topic("alert.fired") + ".dlt")
    assert len(dlt) == 1 and dict(dlt[0].headers)["dlt-reason"] == b"poison"
    assert consumer.committed == 1


def _publish(bus, **kw):
    bus.publish("alert.fired", "recommendations", {"alert": _alert(**kw).model_dump(mode="json")})


@pytest.mark.parametrize(
    "error",
    [
        ConnectionError("refused"),
        redis.exceptions.ConnectionError("refused"),
        redis.exceptions.TimeoutError("slow"),
        psycopg.OperationalError("server closed the connection"),
        psycopg_pool.PoolTimeout("no connection"),
        psycopg.errors.ReadOnlySqlTransaction("failover"),
    ],
    ids=lambda e: type(e).__name__,
)
def test_an_outage_of_a_store_is_waited_out(platform, error):
    delays: list[float] = []
    worker, consumer, bus = _worker(platform, Flaky(platform, 50, error), delays.append)
    _publish(bus)
    worker.poll_once(0)
    assert bus.records(platform.settings.topic("alert.fired") + ".dlt") == []
    assert consumer.committed == 1 and worker.counters["runs"] == 1
    assert delays[:3] == [0.2, 0.4, 0.8] and max(delays) == 5.0 and len(delays) == 50


@pytest.mark.parametrize(
    "error", [psycopg.DataError("NUL"), psycopg.errors.CheckViolation("x"), KeyError("bug")]
)
def test_a_value_the_database_refuses_is_not_taken_for_an_outage(platform, error):
    worker, consumer, bus = _worker(platform, Flaky(platform, 99, error))
    _publish(bus)
    worker.poll_once(0)
    assert len(bus.records(platform.settings.topic("alert.fired") + ".dlt")) == 1
    assert consumer.committed == 1


def test_a_shutdown_during_an_outage_leaves_the_record_uncommitted(platform):
    worker, consumer, bus = _worker(platform, Flaky(platform, 99))
    worker.sleep = lambda s: worker.shutdown()
    _publish(bus)
    worker.run_forever()
    assert consumer.committed == 0 and worker.counters["processed"] == 0


def test_a_poison_record_is_not_committed_before_the_dead_letter_topic_has_it(platform):
    worker, consumer, bus = _worker(platform)
    real, failures = bus.produce_raw, [1, 2]

    def broker(record, wait=True):
        if record.topic.endswith(".dlt") and failures:
            failures.pop()
            raise RuntimeError("Kafka did not acknowledge")
        real(record, wait)

    bus.produce_raw = broker
    real(Record(platform.settings.topic("alert.fired"), b"x", b"not json", []))
    worker.poll_once(0)
    assert len(bus.records(platform.settings.topic("alert.fired") + ".dlt")) == 1
    assert consumer.committed == 1 and failures == []


def test_a_failed_commit_or_run_does_not_stop_the_worker(platform, monkeypatch):
    worker, consumer, bus = _worker(platform)

    def moved(**kw):
        raise RuntimeError("the partition moved")

    def lost(state):
        raise ConnectionError("redis")

    monkeypatch.setattr(consumer, "commit", moved)
    monkeypatch.setattr(worker.service, "run_state", lost)
    _publish(bus)
    assert worker.poll_once(0) is True
    assert worker.counters["processed"] == 1 and worker.counters["runs"] == 0
    assert len(platform.store.stale_runs(-1)) == 1  # for recovery


def test_the_loop_resumes_a_run_that_becomes_stale_later(platform):
    worker, _, _ = _worker(platform)
    worker.stale_after_s, worker.recover_every_s = 0.2, 0.05
    other = IncidentService(platform)
    other.handle_alert(_alert(), run=False)  # its worker dies here, seconds before
    worker.run_forever(idle_exit_s=0.6)
    assert [i["status"] for i in platform.store.list_incidents()] == ["mitigated"]


def test_the_heartbeat_goes_on_during_a_long_run_and_an_outage(platform, tmp_path, monkeypatch):
    monkeypatch.setattr(worker_mod, "HEARTBEAT_EVERY_S", 0.0)
    worker, _, _ = _worker(platform)
    beat = tmp_path / "heartbeat"
    worker.heartbeat_file = str(beat)
    seen = []

    class Watching(StandInModel):
        def complete(self, *args, **kw):
            seen.append(beat.exists())
            beat.unlink(missing_ok=True)
            return super().complete(*args, **kw)

    worker.service.p.model = Watching()
    worker.service.handle_alert(_alert())
    assert len(seen) > 5 and all(seen)  # touched again before every model call
    beat.unlink(missing_ok=True)
    worker._back_off(1, "alert", ConnectionError("down"))
    assert beat.exists()


def test_new_alerts_do_not_wait_until_every_unfinished_run_is_done(platform):
    worker, consumer, bus = _worker(platform)
    worker.stale_after_s = -1
    other = IncidentService(platform)
    for scenario in sorted(platform.scenarios)[:4]:  # left behind by workers that died
        other.handle_alert(other.alert_for(platform.scenarios[scenario]), run=False)
    _publish(bus)
    order = []
    real = worker.service.resume

    def watched(run_id, **kw):
        order.append("alert" if consumer.committed else "unfinished")
        return real(run_id, **kw)

    worker.service.resume = watched
    worker.run_forever(idle_exit_s=0.0)
    assert order[:2] == ["unfinished", "alert"] and len(order) == 5
    assert platform.store.stale_runs(-1) == []


def test_the_time_of_recovery_is_not_idle_time(platform, monkeypatch):
    worker, consumer, _ = _worker(platform)
    polls = []

    def poll(timeout=0.0):
        polls.append(timeout)
        time.sleep(0.05)
        return None

    monkeypatch.setattr(consumer, "poll", poll)
    monkeypatch.setattr(worker.service, "recover", lambda *a, **kw: time.sleep(0.3) or [])
    worker.run_forever(idle_exit_s=0.2)
    assert len(polls) > 3


def test_the_group_waits_for_two_runs_between_polls():
    settings = make_settings(kafka_bootstrap_servers="broker.test:9092")
    limit_s = consumer_config(settings)["max.poll.interval.ms"] / 1000
    assert limit_s > 2 * settings.max_wall_clock_s + settings.http_timeout_s
