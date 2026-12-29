# Author: Animesh Kumar Dubey

"""What callers see, and what is not lost, while a store is down; request limits (offline)."""

import inspect
import json
import socket
import threading
import time
from dataclasses import replace

import psycopg
import pytest
from fastapi.testclient import TestClient

from sqlagent.api import MAX_BODY_BYTES, create_app
from sqlagent.cache import MemoryCache, RedisCache
from sqlagent.config import ConfigError
from sqlagent.events.memory import FakeConsumer, FakeProducer, InMemoryBroker
from sqlagent.events.publisher import EventPublisher, KafkaEvents, PublishError, RecordTooLarge
from sqlagent.events.schemas import header_map
from sqlagent.events.worker import audit_worker
from sqlagent.executor import ExecutionError
from sqlagent.metrics import Registry
from sqlagent.pgpool import with_timeouts
from sqlagent.store.memory import MemoryAppStore
from sqlagent.warehouse.reader import ReaderError, reader_conninfo

from .conftest import WEST_KEY
from .helpers import ScriptedGenerator
from .test_events import SETTINGS, query_event

JSON = {"Content-Type": "application/json"}
DOWN = psycopg.OperationalError('connection to server at "10.0.0.5", port 5432 failed: user "sql_app"')


def down(*_, **__):
    raise DOWN


# -- the API ------------------------------------------------------------------------------


@pytest.fixture
def broken_client(make_runtime, monkeypatch):
    """An API whose database went away after it started."""
    rt = make_runtime()
    monkeypatch.setattr(rt.index, "counts", down)
    monkeypatch.setattr(rt.index, "search", down)
    monkeypatch.setattr(rt.store, "history", down)
    monkeypatch.setattr(rt.store, "ping", lambda: False)
    return TestClient(create_app(rt), raise_server_exceptions=False)


def test_readiness_is_a_503_with_its_checks_when_the_database_is_down(broken_client):
    r = broken_client.get("/readyz")
    assert r.status_code == 503
    assert r.json()["checks"] == {"warehouse": True, "store": False, "index": False, "cache": True}


def test_liveness_and_metrics_do_not_wait_for_a_store(broken_client):
    app = broken_client.app
    [healthz] = [r for r in app.routes if getattr(r, "path", "") == "/healthz"]
    assert inspect.iscoroutinefunction(healthz.endpoint)  # no worker thread that hanging requests could take
    assert broken_client.get("/healthz").status_code == 200
    assert broken_client.get("/metrics").status_code == 200


def test_requests_during_an_outage_say_so_and_name_no_host(broken_client):
    r = broken_client.get("/history")
    assert r.status_code == 503 and r.headers["Retry-After"]
    asked = broken_client.post("/ask", json={"question": "How many stores are there?"})
    assert asked.json()["status"] == "error" and "not available" in asked.json()["summary"]
    assert "10.0.0.5" not in r.text + asked.text and "sql_app" not in r.text + asked.text


def test_an_unreachable_warehouse_is_not_repaired(make_runtime, monkeypatch):
    gen = ScriptedGenerator(["SELECT COUNT(*) FROM stores", "SELECT 1"])
    rt = make_runtime(generator=gen)

    class Away:
        backend, cost_unit = "duckdb", "rows"

        def explain(self, sql):
            raise ExecutionError("the warehouse is not available", "unavailable")

        def info(self):
            return rt.executor.info()

    monkeypatch.setattr(rt.agent, "executor", Away())
    result = rt.agent.ask("How many stores are there?")
    assert result.status == "error" and gen.calls == 1 and result.repairs == 0


def test_a_gauge_that_waits_for_the_database_does_not_hold_up_requests():
    registry = Registry()
    registry.counter("n_total", "n")
    reading, release = threading.Event(), threading.Event()

    def slow():
        reading.set()
        release.wait(5)
        return {}

    registry.gauge("docs", "d", slow)
    scrape = threading.Thread(target=registry.render)
    scrape.start()
    reading.wait(5)
    counted = threading.Thread(target=registry.inc, args=("n_total",))
    counted.start()
    counted.join(1)
    stuck = counted.is_alive()
    release.set()
    scrape.join()
    assert not stuck


def test_metrics_keep_every_digit():
    registry = Registry()
    registry.counter("tokens_total", "t")
    registry.inc("tokens_total", 1_234_567)
    assert "tokens_total 1234567\n" in registry.render()


def test_large_bodies_are_refused_before_they_are_read(make_runtime):
    client = TestClient(create_app(make_runtime()))
    body = json.dumps({"question": "How many stores are there?", "pad": "x" * MAX_BODY_BYTES}).encode()
    assert client.post("/ask", content=body, headers=JSON).status_code == 413
    chunks = (b" " * 64 * 1024 for _ in range(64))  # no Content-Length
    assert client.post("/api/ask", content=chunks, headers=JSON).status_code == 413
    largest = {"query_id": "0" * 32, "rating": "up", "corrected_sql": "\U0001f600" * 8000, "comment": "é" * 2000}
    assert client.post("/feedback", content=json.dumps(largest), headers=JSON).status_code == 404  # read, and unknown


@pytest.mark.parametrize("text", [r"How many \u0000 stores", r"How many \ud800 stores"])
def test_text_that_no_store_can_hold_is_a_422(make_runtime, text):
    client = TestClient(create_app(make_runtime()))
    r = client.post("/ask", content=f'{{"question": "{text}"}}', headers=JSON)
    assert r.status_code == 422 and r.json()["detail"][0]["loc"] == ["body", "question"]


def test_text_from_a_model_that_cannot_be_encoded_still_gives_an_answer(make_runtime):
    from sqlagent.generation.models import parse_draft

    sql = r"SELECT COUNT(*) FROM stores WHERE city <> '\ud800\u0000'"
    draft = parse_draft(f'{{"sql": "{sql}", "assumptions": ["\\ud800"]}}')
    rt = make_runtime(generator=ScriptedGenerator([draft]))
    r = TestClient(create_app(rt)).post("/ask", json={"question": "How many stores are there?"})
    assert r.status_code == 200 and len(rt.store.history()) == 1


def test_results_without_a_json_form_are_null(make_runtime):
    gen = ScriptedGenerator(["SELECT 1 AS a, 1e308 * 10 AS b, EXP(1000.0) AS c FROM stores LIMIT 1"])
    r = TestClient(create_app(make_runtime(generator=gen, max_repairs=0))).post("/ask", json={"question": "too big"})
    assert r.status_code == 200 and "Infinity" not in r.text


# -- who may call -------------------------------------------------------------------------


def test_the_api_refuses_to_start_open_or_with_an_unknown_region(make_runtime):
    with pytest.raises(ConfigError, match="REQUIRE_API_KEYS"):
        create_app(make_runtime(require_api_keys=True))
    with pytest.raises(ConfigError, match="Wset"):
        create_app(make_runtime(api_keys={"k": "Wset"}))
    create_app(make_runtime(require_api_keys=True, api_keys={"k": "West"}))


def test_a_key_that_is_not_ascii_is_a_401(make_runtime):
    client = TestClient(create_app(make_runtime(api_keys={"k": None})))
    assert client.get("/schema", headers={"X-API-Key": "clé".encode()}).status_code == 401


def test_metrics_are_not_served_under_the_public_prefix(make_runtime):
    client = TestClient(create_app(make_runtime()))
    assert client.get("/metrics").status_code == 200 and client.get("/api/metrics").status_code == 404


def test_a_region_does_not_see_the_names_of_other_regions_stores(make_runtime):
    client = TestClient(create_app(make_runtime(api_keys={"all": None, WEST_KEY: "West"})))
    everyone = client.get("/schema", headers={"X-API-Key": "all"}).json()["values"]["stores.store_name"]
    west = client.get("/schema", headers={"X-API-Key": WEST_KEY}).json()["values"]
    assert 0 < len(west["stores.store_name"]) < len(everyone) == 24
    assert len(west["stores.city"]) == len(west["stores.store_name"])


# -- connections --------------------------------------------------------------------------


def test_connections_have_timeouts_unless_the_url_sets_them():
    assert "connect_timeout=3" in with_timeouts("postgresql://u:p@h/db")
    assert "tcp_user_timeout=30000" in with_timeouts("host=h dbname=db")
    assert "connect_timeout=9" in with_timeouts("postgresql://u:p@h/db?connect_timeout=9")


def test_the_reader_connection_is_derived_or_given():
    app = "postgresql://app:secret@db:5432/texttosql?sslmode=require"
    derived = reader_conninfo(app, "texttosql_reader")
    assert "user=texttosql_reader" in derived and "sslmode=require" in derived and "secret" not in derived
    assert derived == reader_conninfo(app, "texttosql_reader") != reader_conninfo(app, "other")
    assert reader_conninfo(app, "texttosql_reader", "postgresql://r:x@db/t") == "postgresql://r:x@db/t"
    with pytest.raises(ReaderError, match="WAREHOUSE_DATABASE_URL"):
        reader_conninfo("postgresql://app@db/texttosql", "texttosql_reader")
    with pytest.raises(ReaderError, match="application login"):
        reader_conninfo(app, "app")


def test_a_silent_redis_costs_one_timeout_not_one_per_call():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)  # accepts connections, never answers
        cache = RedisCache(f"redis://127.0.0.1:{listener.getsockname()[1]}/14", timeout_s=0.2)
        started = time.monotonic()
        for _ in range(10):
            assert cache.get("k") is None and cache.incr_window("r", 1000) == 0
            cache.set("k", "v", 10)
        assert time.monotonic() - started < 1.0


def test_the_memory_cache_stays_within_its_size():
    cache = MemoryCache(max_items=10)
    for i in range(50):
        cache.incr_window(f"rl:{i}", 60_000)
    assert len(cache._data) == 10


# -- the workers --------------------------------------------------------------------------


class Store(MemoryAppStore):
    """Fails with the given errors, one per write, before it works."""

    def __init__(self, *errors):
        super().__init__()
        self.errors = list(errors)

    def record_query(self, entry):
        if self.errors:
            raise self.errors.pop(0)
        return super().record_query(entry)


def make_worker(store, producer=None, events=1, **kw):
    broker = InMemoryBroker(partitions=1)
    good = EventPublisher(FakeProducer(broker), "test", timeout_s=0.5)
    for i in range(events):
        event = query_event(event_id=f"event-{i:04d}", query_id=f"query-{i:04d}")
        good.publish("sql.query.executed", "alice", "sql.query.executed", event)
    publisher = EventPublisher(producer, "test", timeout_s=0.2) if producer else good
    worker = audit_worker(FakeConsumer(broker, "g"), publisher, kw.pop("settings", SETTINGS), store, **kw)
    worker.start()
    return broker, worker


def test_records_wait_for_the_database_and_none_is_lost():
    slept = []
    settings = replace(SETTINGS, kafka_backoff_ms=100, kafka_backoff_max_ms=400)
    store = Store(*[DOWN] * 6)
    broker, worker = make_worker(store, events=3, settings=settings, sleep=slept.append)
    outcomes = [worker.poll_once(0) for _ in range(9)]
    assert outcomes == ["waiting"] * 6 + ["ok"] * 3
    assert slept == [0.1, 0.2, 0.4, 0.4, 0.4, 0.4]  # bounded, never a hot loop
    assert broker.messages("sql.query.executed.dlt") == [] and worker.stats.dead_lettered == 0
    assert [q.event_id for q in store.queries.values()] == ["event-0000", "event-0001", "event-0002"]  # in order
    assert worker.consumer.lag() == 0


def test_a_record_the_database_refuses_is_dead_lettered_at_once():
    broker, worker = make_worker(Store(psycopg.errors.NumericValueOutOfRange("integer out of range")))
    assert worker.poll_once(0) == "dlt" and worker.stats.retried == 0
    [dead] = broker.messages("sql.query.executed.dlt")
    assert header_map(dead.headers())["dlt-attempts"] == "1"


def test_a_dead_letter_that_cannot_be_published_waits_too():
    producer = FakeProducer(InMemoryBroker(), fail=True)
    _, worker = make_worker(Store(psycopg.errors.CheckViolation("no")), producer=producer, sleep=lambda s: None)
    assert worker.poll_once(0) == "waiting" and worker.stats.committed == 0
    assert worker.poll_once(0) == "ok"  # read again


@pytest.mark.parametrize(
    "value,headers",
    [
        (b"[" * 100_000, []),
        (b"{}", [("schema-version", b"../../data\x00")]),
        (json.dumps(query_event(question="a\x00b")).encode(), []),
        (json.dumps(query_event(question="a\ud800b")).encode(), []),
        (json.dumps(query_event(latency_ms=float("nan"))).encode(), []),
        (json.dumps(query_event(occurred_at="yesterday")).encode(), []),
        (b"\xff\xfe", []),
    ],
    ids=["deep", "version", "nul", "surrogate", "nan", "date", "bytes"],
)
def test_records_that_break_the_decoder_are_dead_lettered(value, headers):
    broker, worker = make_worker(MemoryAppStore(), events=0)
    broker.append("sql.query.executed", b"\xffalice", value, headers)
    assert worker.poll_once(0) == "dlt"
    [dead] = broker.messages("sql.query.executed.dlt")
    assert dead.key() == b"\xffalice" and dead.value() == value  # byte for byte


def test_a_record_too_large_for_the_dead_letter_topic_leaves_its_headers_there():
    class Limited(FakeProducer):
        def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
            if len(value) > 100:
                raise KafkaException(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))
            super().produce(topic, key, value, headers, on_delivery)

    from confluent_kafka import KafkaError, KafkaException

    broker, worker = make_worker(MemoryAppStore(), events=0)
    worker.publisher = EventPublisher(Limited(broker), "test")
    with pytest.raises(RecordTooLarge):
        worker.publisher.publish("t", "k", "", {}, raw_value=b"x" * 101)
    broker.append("sql.query.executed", b"alice", b"x" * 500, [])
    assert worker.poll_once(0) == "dlt"
    [dead] = broker.messages("sql.query.executed.dlt")
    assert header_map(dead.headers())["dlt-value-omitted"] == "500 bytes"


def test_sigterm_ends_a_wait_and_leaves_the_record_uncommitted():
    settings = replace(SETTINGS, kafka_backoff_ms=60_000, kafka_backoff_max_ms=60_000)
    _, worker = make_worker(Store(*[DOWN] * 100), settings=settings)
    thread = threading.Thread(target=worker.run)
    thread.start()
    time.sleep(0.3)
    worker.stop()
    thread.join(5)
    assert not thread.is_alive() and worker.stats.waits == 1 and worker.stats.committed == 0


def test_a_failed_commit_does_not_end_the_worker():
    _, worker = make_worker(MemoryAppStore(), events=2)
    commit = worker.consumer.commit
    worker.consumer.commit = down
    assert worker.poll_once(0) == "ok"
    worker.consumer.commit = commit
    assert worker.poll_once(0) == "ok" and worker.stats.committed == 1


def test_a_kafka_outage_costs_one_question_the_timeout_not_all():
    events = KafkaEvents(EventPublisher(FakeProducer(InMemoryBroker(), fail=False), "api", 0.3), SETTINGS)
    events.publisher.producer.poll = lambda timeout=0: time.sleep(timeout)  # no broker ever acknowledges
    waits = []
    for _ in range(3):
        started = time.monotonic()
        with pytest.raises(PublishError):  # still counted as failed
            events.query_executed(query_event())
        waits.append(time.monotonic() - started)
    assert waits[0] >= 0.3 and max(waits[1:]) < 0.1
