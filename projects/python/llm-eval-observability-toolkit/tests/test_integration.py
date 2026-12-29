# Integration tests against real services: Postgres 16 (DATABASE_URL), Redis 7 (REDIS_URL) and
# Kafka 3.9 (KAFKA_BOOTSTRAP_SERVERS). Each test module run uses its own Postgres schema, Redis key
# prefix and Kafka topic prefix, and removes them afterwards, so parallel runs do not collide.
# Skipped unless the variables are set: make integration sets them for the local services.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import threading
import time
import uuid
from dataclasses import replace
from pathlib import Path

import psycopg
import pytest
from jsonschema import Draft202012Validator

from llmobs.bus import OnlineEvalConsumer, ensure_topics, topic_names
from llmobs.config import Scenario
from llmobs.demo import run_demo
from llmobs.judge import Judge, JudgeRequest, RedisVerdictCache, StandinJudge
from llmobs.platform import Platform
from llmobs.redis_support import RedisRateLimiter, redis_client
from llmobs.store.base import EvalRow, OutboxEvent, TraceFilter
from llmobs.store.migrate import MIGRATIONS_DIR, MigrationError, migrate
from llmobs.store.postgres import PostgresStore
from tests.conftest import DATABASE_URL, KAFKA, REDIS_URL, ROOT, hex_id, make_span, needs_kafka, needs_postgres, needs_redis

pytestmark = pytest.mark.integration

RUN = uuid.uuid4().hex[:6]


# ---------------------------------------------------------------- fixtures


@pytest.fixture
def schema():
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL not set")
    name = f"llmobs_it_{uuid.uuid4().hex[:8]}"
    migrate(DATABASE_URL, name)
    yield name
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(f'DROP SCHEMA IF EXISTS "{name}" CASCADE')


@pytest.fixture
def pg_store(schema):
    store = PostgresStore(DATABASE_URL, schema)
    yield store
    store.close()


@pytest.fixture
def redis_prefix():
    if not REDIS_URL:
        pytest.skip("REDIS_URL not set")
    prefix = f"llmobs-py-it-{uuid.uuid4().hex[:6]}:"
    yield prefix
    client = redis_client(REDIS_URL)
    for key in client.scan_iter(prefix + "*"):
        client.delete(key)


@pytest.fixture
def kafka_prefix():
    if not KAFKA:
        pytest.skip("KAFKA_BOOTSTRAP_SERVERS not set")
    prefix = f"llmobs-py-it-{uuid.uuid4().hex[:6]}"
    ensure_topics(KAFKA, prefix)
    yield prefix
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": KAFKA})
    for future in admin.delete_topics(list(topic_names(prefix).values())).values():
        try:
            future.result(15)
        except Exception:
            pass


def full_settings(settings, schema=None, redis_prefix=None, kafka_prefix=None):
    return replace(
        settings,
        database_url=DATABASE_URL if schema else None,
        db_schema=schema or "public",
        redis_url=REDIS_URL if redis_prefix else None,
        redis_prefix=redis_prefix or "x:",
        kafka_bootstrap=KAFKA if kafka_prefix else None,
        kafka_prefix=kafka_prefix or "llmobs-py",
    )


def read_topic(topic: str, expected: int, timeout_s: float = 20.0) -> list:
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA,
            "group.id": f"it-reader-{uuid.uuid4().hex[:6]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    messages, deadline = [], time.monotonic() + timeout_s
    try:
        while len(messages) < expected and time.monotonic() < deadline:
            msg = consumer.poll(0.5)
            if msg is not None and not msg.error():
                messages.append(msg)
    finally:
        consumer.close()
    return messages


# ---------------------------------------------------------------- Postgres


@needs_postgres
def test_migrations_are_idempotent_and_checksummed(schema, tmp_path: Path):
    assert migrate(DATABASE_URL, schema) == []
    changed = tmp_path / "m"
    changed.mkdir()
    for f in MIGRATIONS_DIR.glob("*.sql"):
        (changed / f.name).write_text(f.read_text() + ("\n-- edited" if f.name.startswith("001") else ""))
    with pytest.raises(MigrationError, match="changed after it was applied"):
        migrate(DATABASE_URL, schema, changed)


@needs_postgres
def test_postgres_store_contract(pg_store):
    from llmobs.collector import IngestService, SpanValidator
    from llmobs.config import PriceTable
    from llmobs.metrics import Metrics
    from llmobs.settings import Settings

    paths = Settings.from_env({}).paths
    ingest = IngestService(
        pg_store, PriceTable.load(paths.prices), SpanValidator(json.loads(paths.span_schema.read_text())), Metrics()
    )
    spans = [
        make_span(hex_id(1, 32), hex_id(1, 16), duration_ms=500),
        make_span(hex_id(2, 32), hex_id(2, 16), start_ms=1000, duration_ms=3000, status="ERROR"),
    ]
    assert ingest.ingest_batch({"spans": spans}).accepted == 2
    again = ingest.ingest_batch({"spans": spans})
    assert (again.accepted, again.duplicates) == (0, 2)
    assert pg_store.outbox_pending() == 2  # only the first, new inserts wrote events
    events = pg_store.outbox_batch()
    assert [e.key for e in events] == [hex_id(1, 32), hex_id(2, 32)]
    pg_store.outbox_mark_published([events[0].id])
    assert pg_store.outbox_pending() == 1
    from tests.conftest import DAY_NS

    assert len(pg_store.llm_points(DAY_NS, DAY_NS + 500_000_000)) == 1  # end time 0.5 s is inside (start, end]
    assert len(pg_store.llm_points(DAY_NS + 500_000_000, DAY_NS + 10**10)) == 1
    found = pg_store.find_traces(TraceFilter(status="ERROR"))
    assert [t[0].trace_id for t in found] == [hex_id(2, 32)]
    assert pg_store.find_traces(TraceFilter(min_latency_ms=1000))[0][0].trace_id == hex_id(2, 32)
    assert pg_store.get_trace(hex_id(1, 32))[0].cost_usd is not None
    from datetime import UTC, datetime

    row = EvalRow(hex_id(1, 16), hex_id(1, 32), "pii_leak", True, 0.0, "ok", "a", "r", "m", DAY_NS + 1, datetime.now(UTC))
    assert len(pg_store.insert_evals([row, row])) == 1 and pg_store.insert_evals([row]) == []
    assert len(pg_store.evals(DAY_NS, DAY_NS + 10, "pii_leak")) == 1
    pg_store.save_run({"run_id": "offline-x", "created_at": "2026-12-01T00:00:00.000Z", "summary": {}, "items": []})
    assert pg_store.list_runs()[0]["run_id"] == "offline-x" and pg_store.get_run("nope") is None


@needs_postgres
def test_one_open_alert_per_rule_is_enforced_by_the_database(pg_store):
    from datetime import UTC, datetime

    from llmobs.store.base import AlertRow

    now = datetime(2026, 12, 1, tzinfo=UTC)
    first = AlertRow("a" * 32, "r", "latency_p95", "r", "warning", "pending", 1.0, 1.0, {}, now, None, None, now, "s")
    assert pg_store.transition_alert(first, None, [])
    assert not pg_store.transition_alert(replace(first, alert_id="b" * 32), None, [])
    firing = replace(first, state="firing", fired_at=now)
    event = OutboxEvent("alerts.v1", "r", {"state": "firing"})
    assert pg_store.transition_alert(firing, "pending", [event])
    assert not pg_store.transition_alert(firing, "pending", [event])  # the same transition twice: one event
    assert pg_store.outbox_pending() == 1 and pg_store.open_alert("r").state == "firing"


@needs_postgres
def test_demo_day_on_postgres_matches_the_in_memory_golden(settings, shared, schema, items):
    platform = Platform.build(full_settings(settings, schema=schema), shared=shared)
    try:
        summary = run_demo(platform, Scenario.load(settings.paths.scenario), items)
    finally:
        platform.close()
    golden = json.loads((ROOT / "tests" / "fixtures" / "golden" / "demo_day.json").read_text())
    assert json.loads(json.dumps(summary["alert_timeline"])) == golden["alert_timeline"]
    assert summary["spans_by_kind"] == golden["spans_by_kind"]


@needs_postgres
def test_postgres_refuses_only_the_bad_spans_of_a_batch(settings, shared, schema):
    from fastapi.testclient import TestClient

    from llmobs.api import create_app
    from tests.test_reliability import BAD_SPANS, spans

    platform = Platform.build(full_settings(settings, schema=schema), shared=shared)
    try:
        with TestClient(create_app(platform)) as client:
            for n, spoil in enumerate(BAD_SPANS.values()):
                batch = spans(4, first=n * 10 + 1)
                spoil(batch[1])
                body = client.post("/v1/traces", content=json.dumps({"spans": batch})).json()
                assert body["accepted"] == 3 and [r["index"] for r in body["rejected"]] == [1]
            everything = client.get("/v1/traces?limit=500").json()["traces"]
            assert len(everything) == 3 * len(BAD_SPANS)
            assert client.get("/v1/traces?limit=500&route=&app=&model=&status=").json()["traces"] == everything
    finally:
        platform.close()


@needs_postgres
def test_window_queries_leave_offline_runs_out_like_the_memory_store(settings, shared, schema):
    from tests.conftest import DAY_NS

    spans = [make_span(hex_id(i, 32), hex_id(i, 16), start_ms=i * 1000, app=app) for i, app in enumerate(("a", None, "b"), 1)]
    spans.append(make_span(hex_id(9, 32), hex_id(9, 16), start_ms=9000, app="offline-eval"))
    answers = []
    for chosen in (full_settings(settings, schema=schema), settings):
        platform = Platform.build(chosen, shared=shared)
        platform.ingest.ingest_batch({"spans": spans})
        window, store = (DAY_NS, DAY_NS + 10**11), platform.store
        answers.append(
            (
                sorted(store.llm_points(*window), key=lambda p: p.end_ns),
                len(store.llm_points(*window, app="offline-eval")),
                [store.cost_sum(*window), store.cost_sum(*window, app="a"), store.cost_sum(0, 1)],
                [store.latest_end_ns(DAY_NS + 10**11), store.latest_end_ns(DAY_NS + 2 * 10**9), store.latest_end_ns(5)],
            )
        )
        platform.close()
    assert answers[0] == answers[1] and len(answers[0][0]) == 3 and answers[0][1] == 1


@needs_postgres
def test_two_engines_on_one_database_publish_a_transition_once(settings, shared, schema):
    import threading

    from tests.test_collector import at, engine, ingest_llm, rule

    a, b = (Platform.build(full_settings(settings, schema=schema), shared=shared) for _ in range(2))
    try:
        ingest_llm(a, 3, 0, 2000)
        for minute in (1, 3, 20):
            found: list = []
            engines = [engine(p, rule(for_s=60)) for p in (a, b)]
            threads = [threading.Thread(target=lambda e=e, m=minute, f=found: f.append(e.evaluate(at(m)))) for e in engines]
            [t.start() for t in threads]
            [t.join() for t in threads]
            assert sum(len(f["transitions"]) for f in found) == 1
        with psycopg.connect(DATABASE_URL) as conn:
            rows = conn.execute(f'SELECT payload->>\'state\' FROM "{schema}".outbox WHERE topic = \'alerts.v1\' ORDER BY id')
            assert [r[0] for r in rows.fetchall()] == ["firing", "resolved"]
    finally:
        a.close()
        b.close()


@needs_postgres
def test_one_relay_at_a_time_and_old_events_are_deleted(pg_store, schema):
    from llmobs.bus import InProcessBus, OutboxRelay

    def append(n: int) -> None:
        with pg_store.pool.connection() as conn:
            for i in range(n):
                pg_store._outbox_insert(conn, OutboxEvent("alerts.v1", "k", {"n": i}))

    append(3)
    other = PostgresStore(DATABASE_URL, schema)
    try:
        with pg_store.relay_lock() as mine:
            assert mine and OutboxRelay(other, InProcessBus()).drain() == 0  # the other replica waits its turn
        assert OutboxRelay(other, InProcessBus()).drain() == 3
    finally:
        other.close()
    append(1)
    pg_store.outbox_mark_failed({4: "too large"})
    append(1)
    with pg_store.pool.connection() as conn:
        assert conn.execute("SELECT error FROM outbox WHERE id = 4").fetchone()["error"] == "too large"
        conn.execute("UPDATE outbox SET published_at = now() - interval '8 days' WHERE id <= 2")
    assert pg_store.outbox_cleanup(7) == 2 and pg_store.outbox_pending() == 1
    with pg_store.pool.connection() as conn:
        assert [r["id"] for r in conn.execute("SELECT id FROM outbox ORDER BY id").fetchall()] == [3, 4, 5]


class Wire:
    """A TCP proxy in front of Postgres that can be cut, for a database that goes away and returns."""

    def __init__(self, host: str, port: int) -> None:
        import socket
        import threading

        self.target, self.up, self.open = (host, port), True, []
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        import socket
        import threading

        while True:
            try:
                client, _ = self.server.accept()
            except OSError:
                return
            if not self.up:
                client.close()
                continue
            upstream = socket.create_connection(self.target)
            self.open += [client, upstream]
            for a, b in ((client, upstream), (upstream, client)):
                threading.Thread(target=self._copy, args=(a, b), daemon=True).start()

    @staticmethod
    def _copy(a, b) -> None:
        try:
            while data := a.recv(65536):
                b.sendall(data)
        except OSError:
            pass
        for s in (a, b):
            s.close()

    def cut(self) -> None:
        import socket

        self.up = False
        for s in self.open:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.open = []

    def close(self) -> None:
        self.cut()
        self.server.close()


@needs_postgres
def test_a_database_that_goes_away_is_noticed_quickly_and_used_again(settings, shared, schema):
    from fastapi.testclient import TestClient

    from llmobs.api import create_app
    from llmobs.store.base import store_unavailable

    info = psycopg.conninfo.conninfo_to_dict(DATABASE_URL)
    wire = Wire(info["host"], int(info.get("port", 5432)))
    url = psycopg.conninfo.make_conninfo(DATABASE_URL, host="127.0.0.1", port=wire.port)
    platform = Platform.build(replace(full_settings(settings, schema=schema), database_url=url), shared=shared)
    try:
        with TestClient(create_app(platform)) as client:
            assert client.get("/readyz").status_code == 200
            wire.cut()
            started = time.monotonic()
            assert client.get("/readyz").status_code == 503
            assert client.get("/metrics").status_code == 200
            assert time.monotonic() - started < 8
            with pytest.raises(psycopg.OperationalError) as err:  # the consumer waits on these errors
                platform.store.insert_evals([_eval_row()])
            assert store_unavailable(err.value)
            wire.up = True
            deadline = time.monotonic() + 20
            while client.get("/readyz").status_code != 200:
                assert time.monotonic() < deadline
                time.sleep(0.2)
            assert len(platform.store.insert_evals([_eval_row()])) == 1
    finally:
        platform.close()
        wire.close()


@needs_postgres
@pytest.mark.parametrize(
    ("action", "outage"),
    [
        ("PERFORM pg_terminate_backend(pg_backend_pid());", True),  # the connection dies inside the transaction
        ("RAISE EXCEPTION 'starting up' USING ERRCODE = '57P03';", True),
        ("RAISE EXCEPTION 'bad value' USING ERRCODE = '22023';", False),  # the record's fault: dead letter
    ],
)
def test_only_an_outage_of_the_database_is_waited_out(pg_store, action, outage):
    from llmobs.store.base import store_unavailable

    with pg_store.pool.connection() as conn:
        conn.execute(f"CREATE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN {action} RETURN NEW; END $$")
        conn.execute("CREATE TRIGGER fail BEFORE INSERT ON eval_results FOR EACH ROW EXECUTE FUNCTION fail()")
    with pytest.raises(psycopg.Error) as err:
        pg_store.insert_evals([_eval_row()])
    assert store_unavailable(err.value) is outage
    with pg_store.pool.connection() as conn:
        conn.execute("DROP TRIGGER fail ON eval_results")
    assert len(pg_store.insert_evals([_eval_row()])) == 1


def _eval_row() -> EvalRow:
    from datetime import UTC, datetime

    return EvalRow(hex_id(1, 16), hex_id(1, 32), "pii_leak", True, 0.0, "ok", "a", "r", "m", 1, datetime.now(UTC))


# ---------------------------------------------------------------- Redis


@needs_redis
def test_redis_rate_limiter_and_judge_cache(redis_prefix, shared):
    client = redis_client(REDIS_URL)
    now = [600.0]
    limiter = RedisRateLimiter(client, redis_prefix, 2, clock=lambda: now[0])
    assert limiter.allow("k")[0] and limiter.allow("k")[0] and not limiter.allow("k")[0]
    assert limiter.allow("other")[0]
    now[0] += 60
    assert limiter.allow("k")[0]
    keys = [k.decode() for k in client.scan_iter(f"{redis_prefix}ratelimit:*")]
    assert len(keys) == 3 and all(client.ttl(k) > 0 for k in keys)
    assert not any(":k:" in k or ":other:" in k for k in keys)  # API keys are secrets: only their hash
    ev = shared.evaluators
    judge = Judge(StandinJudge(ev.stopwords, ev.refusal_phrases), RedisVerdictCache(client, redis_prefix))
    req = JudgeRequest("rubric", "alpha bravo charlie", (), "alpha bravo charlie delta echo foxtrot")
    first = judge.judge(req)
    fresh = Judge(StandinJudge(ev.stopwords, ev.refusal_phrases), RedisVerdictCache(client, redis_prefix))
    assert fresh.judge(req) == first and fresh.hits == 1
    assert 0 < client.ttl(f"{redis_prefix}judge:{judge.key(req)}") <= 7 * 24 * 3600


@needs_redis
def test_api_rate_limit_is_shared_through_redis(settings, shared, redis_prefix):
    from fastapi.testclient import TestClient

    from llmobs.api import create_app

    s = replace(full_settings(settings, redis_prefix=redis_prefix), api_keys=frozenset({"k"}), ingest_rate_per_min=3)
    a, b = Platform.build(s, shared=shared), Platform.build(s, shared=shared)  # two replicas, one Redis
    with TestClient(create_app(a)) as ca, TestClient(create_app(b)) as cb:
        codes = [c.post("/v1/traces", json={"spans": []}, headers={"X-API-Key": "k"}).status_code for c in (ca, cb, ca, cb)]
    assert codes[:3] == [200, 200, 200] and codes[3] == 429


# ---------------------------------------------------------------- Kafka (with Postgres)


@needs_kafka
@needs_postgres
def test_outbox_relay_publishes_keyed_span_events(settings, shared, schema, kafka_prefix):
    platform = Platform.build(full_settings(settings, schema=schema, kafka_prefix=kafka_prefix), shared=shared)
    try:
        spans = [make_span(hex_id(7, 32), hex_id(70 + k, 16), start_ms=k) for k in range(3)]
        platform.ingest.ingest_batch({"spans": spans})
        assert platform.relay.drain() == 3 and platform.store.outbox_pending() == 0
    finally:
        platform.close()
    messages = read_topic(f"{kafka_prefix}.spans.v1", 3)
    validator = Draft202012Validator(json.loads((ROOT / "schemas" / "span.ingested.v1.schema.json").read_text()))
    assert len(messages) == 3 and {m.key() for m in messages} == {hex_id(7, 32).encode()}
    assert len({m.partition() for m in messages}) == 1  # one trace, one partition, in order
    for m in messages:
        validator.validate(json.loads(m.value()))
        assert dict(m.headers())["schema-version"] == b"1"


@needs_kafka
@needs_postgres
def test_online_eval_consumer_commits_after_storing_and_dead_letters_poison(settings, shared, schema, kafka_prefix):
    platform = Platform.build(full_settings(settings, schema=schema, kafka_prefix=kafka_prefix), shared=shared)
    try:
        invoice = '{"invoice_number":"A","vendor":"V","total":1,"currency":"USD","due_date":"2027-01-01"}'
        spans = [
            make_span(hex_id(k + 1, 32), hex_id(k + 1, 16), route="extract.invoice", app="inv", completion=invoice)
            for k in range(3)
        ]
        platform.ingest.ingest_batch({"spans": spans})
        platform.relay.drain()
        from confluent_kafka import Producer

        producer = Producer({"bootstrap.servers": KAFKA})
        producer.produce(f"{kafka_prefix}.spans.v1", key=b"poison", value=b"{not json")
        producer.flush(10)
        message = json.loads((ROOT / "schemas" / "span.ingested.v1.schema.json").read_text())
        consumer = OnlineEvalConsumer(KAFKA, kafka_prefix, platform.online.handle, message_schema=message)
        consumer.run(max_messages=4, idle_timeout_s=20)
        assert consumer.processed == 4 and consumer.dead_lettered == 1
        evals = platform.store.evals(0, 2**62)
        assert len(evals) == 9 and {e.evaluator for e in evals} == {"json_schema", "pii_leak", "latency_slo"}
        # Offsets were committed: the same group sees nothing new.
        again = OnlineEvalConsumer(KAFKA, kafka_prefix, platform.online.handle)
        again.run(idle_timeout_s=3)
        assert again.processed == 0
        # Redelivery to another group changes nothing in the store (idempotent results).
        replay = OnlineEvalConsumer(KAFKA, kafka_prefix, platform.online.handle, group=f"{kafka_prefix}.replay")
        replay.run(max_messages=3, idle_timeout_s=20)
        assert len(platform.store.evals(0, 2**62)) == 9
    finally:
        platform.close()
    dlt = read_topic(f"{kafka_prefix}.online-evals.dlt", 1)
    headers = dict(dlt[0].headers())
    assert dlt[0].key() == b"poison" and headers["original-topic"] == f"{kafka_prefix}.spans.v1".encode()
    assert headers["attempts"] == b"1" and headers["original-partition"].isdigit() and headers["original-offset"].isdigit()


@needs_kafka
def test_partitions_paused_in_an_outage_are_read_again_after_a_rebalance(kafka_prefix):
    """A partition paused by one consumer moves to a second one and comes back: it must not stay paused."""
    from confluent_kafka import Producer

    topic, producer = topic_names(kafka_prefix)["spans.v1"], Producer({"bootstrap.servers": KAFKA})
    seen, away = set(), threading.Event()
    away.set()

    def send(first: int) -> None:
        for n in range(first, first + 30):
            producer.produce(topic, json.dumps({"n": n}).encode(), partition=n % 3)
        producer.flush(10)

    def wait_for(done, timeout_s: float = 40.0) -> None:
        deadline = time.monotonic() + timeout_s
        while not done() and time.monotonic() < deadline:
            time.sleep(0.1)
        assert done()

    waited = threading.Event()

    def paused_then_working(message):
        if away.is_set():
            waited.set()
            raise psycopg.OperationalError("away")
        seen.add(message["n"])

    by_second = set()
    first = OnlineEvalConsumer(KAFKA, kafka_prefix, paused_then_working)
    second = OnlineEvalConsumer(KAFKA, kafka_prefix, lambda m: by_second.add(m["n"]))
    threads = [threading.Thread(target=c.run, daemon=True) for c in (first, second)]
    try:
        send(0)
        threads[0].start()
        wait_for(waited.is_set)
        time.sleep(1.5)  # every partition of the first consumer is paused by now
        threads[1].start()
        wait_for(lambda: by_second)  # the second one took over a part of them
        away.clear()
        wait_for(lambda: len(seen | by_second) == 30)
        second.stop()
        threads[1].join(20)
        send(30)
        wait_for(lambda: seen >= set(range(30, 60)))
    finally:
        away.clear()
        for consumer, thread in zip((first, second), threads, strict=True):
            consumer.stop()
            if thread.is_alive():
                thread.join(20)


@needs_kafka
@needs_postgres
def test_the_largest_span_goes_through_and_a_message_too_large_does_not_stop_the_rest(settings, shared, schema, kafka_prefix):
    platform = Platform.build(full_settings(settings, schema=schema, kafka_prefix=kafka_prefix), shared=shared)
    try:
        with platform.store.pool.connection() as conn:  # as an earlier version could have stored it
            platform.store._outbox_insert(conn, OutboxEvent("spans.v1", "big", {"text": "x" * 2_000_000}))
        documents = {"llmobs.retrieval.documents": ["\u00e9" * 8000] * 54}  # about 865,000 bytes in UTF-8
        assert platform.ingest.ingest_batch({"spans": [make_span(extra=documents)]}).accepted == 1
        assert platform.relay.drain() == 1 and platform.store.outbox_pending() == 0
        assert platform.metrics.outbox_failed._value.get() == 1
    finally:
        platform.close()
    messages = read_topic(f"{kafka_prefix}.spans.v1", 1)
    assert [m.key() for m in messages] == [b"a" * 32] and len(messages[0].value()) > 850_000


@needs_kafka
@needs_postgres
@needs_redis
def test_full_stack_api_to_alert_topic(settings, shared, schema, kafka_prefix, redis_prefix):
    from fastapi.testclient import TestClient

    from llmobs.api import create_app

    platform = Platform.build(full_settings(settings, schema, redis_prefix, kafka_prefix), shared=shared)
    try:
        with TestClient(create_app(platform)) as client:
            spans = [
                make_span(hex_id(k + 1, 32), hex_id(k + 1, 16), start_ms=k * 1000, duration_ms=4000, route="support.answer")
                for k in range(3)
            ]
            assert client.post("/v1/traces", json={"spans": spans}).json()["accepted"] == 3
            assert client.get("/readyz").json()["store"] == "postgres"
            platform.relay.drain()
            consumer = OnlineEvalConsumer(KAFKA, kafka_prefix, platform.online.handle)
            consumer.run(max_messages=3, idle_timeout_s=20)
            client.post("/v1/alerts/evaluate?at=2026-12-01T00:01:00Z")
            client.post("/v1/alerts/evaluate?at=2026-12-01T00:11:00Z")
            platform.relay.drain()
            alerts = client.get("/v1/alerts?state=firing").json()["alerts"]
            assert [a["rule"] for a in alerts] == ["support-p95-latency"]
            traces = client.get("/v1/traces").json()["traces"]
            assert len(traces) == 3
    finally:
        platform.close()
    messages = read_topic(f"{kafka_prefix}.alerts.v1", 1)
    payload = json.loads(messages[0].value())
    Draft202012Validator(json.loads((ROOT / "schemas" / "alert.v1.schema.json").read_text())).validate(payload)
    assert messages[0].key() == b"support-p95-latency" and payload["state"] == "firing"


@needs_kafka
def test_topics_have_the_designed_partitions(kafka_prefix):
    from confluent_kafka.admin import AdminClient

    topics = AdminClient({"bootstrap.servers": KAFKA}).list_topics(timeout=10).topics
    names = topic_names(kafka_prefix)
    assert len(topics[names["spans.v1"]].partitions) == 3
    assert len(topics[names["alerts.v1"]].partitions) == 1
    assert ensure_topics(KAFKA, kafka_prefix) == []  # idempotent
    assert ensure_topics(KAFKA, kafka_prefix, create=False) == []  # check-only mode finds them
    with pytest.raises(LookupError):
        ensure_topics(KAFKA, kafka_prefix + "-absent", create=False)
