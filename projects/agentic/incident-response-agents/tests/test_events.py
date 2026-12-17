# Tests for the event bus and worker: schemas, poison records, redelivery,
# retries and the dead letter topic.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json

import pytest

from incident_agents.events.bus import (
    MemoryBus,
    MemoryConsumer,
    PoisonRecord,
    Record,
    SchemaError,
    decode,
    header,
)
from incident_agents.events.worker import AlertWorker
from incident_agents.models import Alert
from incident_agents.service import IncidentService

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
    def __init__(self, platform, failures):
        super().__init__(platform)
        self.failures = failures

    def handle_alert(self, alert, **kw):
        if self.failures:
            self.failures -= 1
            raise ConnectionError("database unavailable")
        return super().handle_alert(alert, **kw)


def test_transient_failures_are_retried_with_backoff(platform):
    delays: list[float] = []
    worker, consumer, bus = _worker(platform, Flaky(platform, 2), delays.append)
    bus.publish("alert.fired", "recommendations", {"alert": _alert().model_dump(mode="json")})
    worker.poll_once(0)
    assert worker.counters["retries"] == 2 and delays == [0.2, 0.4]
    assert worker.counters["processed"] == 1 and consumer.committed == 1


def test_persistent_failures_end_in_the_dead_letter_topic(platform):
    worker, consumer, bus = _worker(platform, Flaky(platform, 99))
    bus.publish("alert.fired", "recommendations", {"alert": _alert().model_dump(mode="json")})
    worker.poll_once(0)
    dlt = bus.records(platform.settings.topic("alert.fired") + ".dlt")
    headers = {k: v.decode() for k, v in dlt[0].headers}
    assert headers["dlt-reason"] == "retries_exhausted" and headers["attempts"] == "3"
    assert headers["error-type"] == "ConnectionError"
    assert consumer.committed == 1 and platform.store.list_incidents() == []


def test_run_forever_touches_the_heartbeat_and_exits_when_idle(platform, tmp_path):
    worker, _, bus = _worker(platform)
    bus.publish("alert.fired", "recommendations", {"alert": _alert().model_dump(mode="json")})
    beat = tmp_path / "heartbeat"
    worker.run_forever(idle_exit_s=0.0, heartbeat_file=str(beat))
    assert beat.exists() and worker.counters["runs"] == 1
