# Unit tests for the command line entry points (demo, relay, statement consumer, migrate)
# wired to in-memory stores and fake Kafka clients, the relay loop's failure handling, the
# Kafka helpers and the schema registry's error cases.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import runpy
import sys
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from ledger import consumer as consumer_mod
from ledger import demo, relay
from ledger.api import create_app
from ledger.config import Settings
from ledger.events import kafka as kafka_mod
from ledger.events.schemas import SchemaError, SchemaRegistry
from ledger.metrics import Metrics
from ledger.relay import LocalProjectionPublisher, OutboxRelay, build_publisher
from ledger.store import build_store
from ledger.store.memory import MemoryStore
from tests.conftest import make_runtime
from tests.kafka_fakes import FakeConsumer, FakeKafkaError, FakeProducer
from tests.realm import Realm

# ---- demo --------------------------------------------------------------------------------


def test_demo_in_process_prints_the_report_and_writes_files(tmp_path, capsys):
    out = tmp_path / "data"
    result_file = tmp_path / "result.json"
    code = demo.main(["--write-data", str(out), "--json", str(result_file)])
    assert code == 0
    text = capsys.readouterr().out
    assert text.startswith("payments: 200")
    assert "trial balance: balanced=True" in text
    assert "re-running the day 2 file returned the identical report: True" in text
    assert "outbox events relayed to the statement projection:" in text
    assert "  statement " in text and "net payable" in text
    assert sorted(p.name for p in out.iterdir()) == ["settlement-day1.csv", "settlement-day2.csv"]
    result = json.loads(result_file.read_text())
    assert result["payments"] == 200 and result["outbox_published"] > 0


def test_demo_against_a_live_api_uses_fresh_keys(tmp_path, monkeypatch, capsys):
    import httpx

    client, runtime = demo.in_process_client(5)
    opened = []

    def live(base_url, timeout):
        opened.append(base_url)
        return client

    monkeypatch.setattr(httpx, "Client", live)
    monkeypatch.chdir(tmp_path)
    assert demo.main(["--base-url", "http://ledger:8000"]) == 0
    text = capsys.readouterr().out
    assert opened == ["http://ledger:8000"]
    assert "outbox events relayed" not in text  # the live API relays by itself
    assert (tmp_path / "out" / "settlement-day1.csv").exists()


def test_the_demo_signs_in_when_the_api_asks_for_it(monkeypatch):
    import httpx

    realm = Realm()
    monkeypatch.setenv("OIDC_ISSUER_URI", realm.issuer)
    asked = []

    def token(url, data, auth, timeout):
        asked.append((url, data["grant_type"], auth[0]))
        robot = realm.person("demo-robot", "payments-operator", "finance", "admin")
        return httpx.Response(200, json={"access_token": robot})

    monkeypatch.setattr(httpx, "post", token)
    client = TestClient(create_app(make_runtime(sign_in=realm.sign_in), start_relay=False))
    try:
        assert demo.sign_in_if_asked(client) is True
        assert asked == [(f"{realm.issuer}/protocol/openid-connect/token", "client_credentials", "demo-robot")]
        assert demo.run_demo(client, seed=42, payments=8)["trial_balance"]["balanced"] is True
        assert demo.sign_in_if_asked(client) is False  # its token is still good
    finally:
        realm.close()


@pytest.mark.parametrize("payments", [1, 2, 8])
def test_a_very_short_demo_works(payments, capsys):
    assert demo.main(["--payments", str(payments)]) == 0
    assert capsys.readouterr().out.startswith(f"payments: {payments} ")


def test_a_demo_without_payments_is_refused(capsys):
    with pytest.raises(SystemExit):
        demo.main(["--payments", "0"])
    assert "--payments must be at least 1" in capsys.readouterr().err


# ---- relay -------------------------------------------------------------------------------


class BrokenStore:
    def relay_outbox(self, batch, publish, clock):
        raise RuntimeError("database restarting")


def test_relay_pass_survives_a_database_error():
    metrics = Metrics()
    r = OutboxRelay(BrokenStore(), publish=lambda row: None, metrics=metrics)
    assert r.run_once() == (0, 1)
    assert r.drain() == 0
    assert metrics.get("ledger_outbox_publish_failures_total") == 2


def test_relay_loop_publishes_in_the_background(api, merchant):
    api.payment(2_000, capture=True)
    store = api.runtime.store
    assert store.outbox_pending() > 0
    sent = []
    loop = OutboxRelay(store, publish=sent.append, metrics=Metrics(), batch=1, interval_s=0.01)
    loop.start()
    deadline = time.monotonic() + 5
    while store.outbox_pending() and time.monotonic() < deadline:
        time.sleep(0.01)
    loop.stop()
    assert store.outbox_pending() == 0 and len(sent) == 3


def test_relay_loop_backs_off_after_failures():
    waits = []
    r = OutboxRelay(BrokenStore(), publish=lambda row: None, metrics=Metrics(), interval_s=0.5)

    class Stop:
        def __init__(self):
            self.n = 0

        def is_set(self):
            return self.n >= 2

        def wait(self, seconds):
            waits.append(seconds)
            self.n += 1

    r._stop = Stop()
    r._loop()
    assert waits == [2.0, 2.0]


def test_build_publisher_picks_kafka_or_the_local_projection(monkeypatch):
    local = build_publisher(Settings(), MemoryStore())
    assert isinstance(local, LocalProjectionPublisher)
    created = []
    monkeypatch.setattr(kafka_mod, "make_producer", lambda settings, role: FakeProducer())
    monkeypatch.setattr(kafka_mod, "ensure_topics", lambda settings: created.append(True) or [])
    on = build_publisher(Settings(kafka_bootstrap_servers="b:9092", kafka_create_topics=True), MemoryStore())
    assert isinstance(on, relay.KafkaOutboxPublisher) and created == [True]


@pytest.fixture
def services(monkeypatch):
    """DATABASE_URL and KAFKA_BOOTSTRAP_SERVERS set, but served by an in-memory store and fakes."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@db:5432/ledger")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
    store = MemoryStore()
    topics = []
    import ledger.store as store_pkg
    import ledger.store.postgres as pg

    monkeypatch.setattr(store_pkg, "build_store", lambda settings: store)
    monkeypatch.setattr(pg.PostgresStore, "connect", classmethod(lambda cls, settings: store))
    monkeypatch.setattr(kafka_mod, "make_producer", lambda settings, role: FakeProducer())
    monkeypatch.setattr(kafka_mod, "make_consumer", lambda settings, group_id=None: FakeConsumer([]))
    monkeypatch.setattr(kafka_mod, "ensure_topics", lambda settings: topics.append(True) or [])
    monkeypatch.setattr(consumer_mod.signal, "signal", lambda sig, handler: None)
    return SimpleNamespace(store=store, topics=topics)


def test_relay_main_needs_database_and_kafka(monkeypatch):
    with pytest.raises(SystemExit) as exc:
        relay.main(["--once"])
    assert exc.value.code == 2


def test_relay_main_once_drains_and_closes(services, capsys):
    assert relay.main(["--once", "--create-topics"]) == 0
    assert capsys.readouterr().out.strip() == "published 0"
    assert services.topics == [True]


def test_relay_main_runs_until_interrupted(services, monkeypatch):
    import threading

    def interrupt(self, timeout=None):
        raise KeyboardInterrupt

    monkeypatch.setattr(threading.Event, "wait", interrupt)
    monkeypatch.setattr(OutboxRelay, "start", lambda self: None)
    assert relay.main([]) == 0


# ---- statement consumer ------------------------------------------------------------------


def test_consumer_main_needs_database_and_kafka():
    with pytest.raises(SystemExit) as exc:
        consumer_mod.main([])
    assert exc.value.code == 2


def test_consumer_main_consumes_until_idle(services, capsys):
    assert consumer_mod.main(["--idle-timeout", "0", "--create-topics"]) == 0
    stats = json.loads(capsys.readouterr().out)
    assert stats["consumed"] == 0 and services.topics == [True]


def test_consumer_main_stops_on_ctrl_c(services, monkeypatch):
    def interrupted(self, *args):
        raise KeyboardInterrupt

    monkeypatch.setattr(consumer_mod.StatementConsumer, "run", interrupted)
    assert consumer_mod.main([]) == 0


def test_consumer_commit_failure_is_counted():
    class NoCommit(FakeConsumer):
        def commit(self, offsets=None, asynchronous=True):
            raise RuntimeError("rebalance in progress")

    worker = consumer_mod.StatementConsumer(
        Settings(kafka_bootstrap_servers="b:9092"),
        NoCommit([]),
        FakeProducer(),
        MemoryStore(),
        topic_partition=lambda t, p, o: (t, p, o),
    )
    msg = SimpleNamespace(topic=lambda: "t", partition=lambda: 0, offset=lambda: 4)
    worker._commit([msg])
    assert worker.stats.commit_failures == 1


# ---- migrate, stores and Kafka helpers ---------------------------------------------------


def test_migrate_needs_a_database_url(capsys):
    from ledger import migrate

    with pytest.raises(SystemExit) as exc:
        migrate.main([])
    assert exc.value.code == 2 and "set DATABASE_URL" in capsys.readouterr().err


def test_build_store_is_in_memory_without_a_database():
    assert isinstance(build_store(Settings()), MemoryStore)


def test_real_kafka_clients_can_be_built_without_a_broker():
    settings = Settings(kafka_bootstrap_servers="127.0.0.1:1")
    assert kafka_mod.make_producer(settings, "test").flush(0) == 0
    kafka_mod.make_consumer(settings).close()
    with pytest.raises(ValueError, match="KAFKA_BOOTSTRAP_SERVERS is not set"):
        kafka_mod.connection_config(Settings())


def test_error_logger_logs_each_code_once_a_minute(caplog, monkeypatch):
    ticks = iter([0.0, 30.0, 61.0])
    monkeypatch.setattr(kafka_mod.time, "monotonic", lambda: next(ticks))
    on_error = kafka_mod._error_logger("api producer")
    with caplog.at_level("WARNING"):
        for _ in range(3):
            on_error(FakeKafkaError(-195, "all brokers down"))
    assert caplog.text.count("kafka api producer client error") == 2


def test_ensure_topics_creates_missing_and_skips_existing(monkeypatch):
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka import admin as admin_mod

    settings = Settings(kafka_bootstrap_servers="b:9092", kafka_replication_factor=3)
    outcomes = {
        settings.topic_payment_events: None,
        settings.topic_payment_events_dlt: KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS)),
    }
    requested = []

    class Admin:
        def __init__(self, conf):
            self.conf = conf

        def create_topics(self, topics, operation_timeout, request_timeout):
            requested.extend((t.topic, t.num_partitions, t.replication_factor) for t in topics)
            return {
                t.topic: SimpleNamespace(result=lambda timeout, e=outcomes[t.topic]: _maybe_raise(e)) for t in topics
            }

    monkeypatch.setattr(admin_mod, "AdminClient", Admin)
    assert kafka_mod.ensure_topics(settings) == [settings.topic_payment_events]
    assert requested[1] == (settings.topic_payment_events_dlt, 1, 3)

    outcomes[settings.topic_payment_events] = KafkaException(KafkaError(KafkaError.CLUSTER_AUTHORIZATION_FAILED))
    with pytest.raises(KafkaException):
        kafka_mod.ensure_topics(settings)


def _maybe_raise(exc):
    if exc is not None:
        raise exc


def test_sync_publisher_timeout_delivery_error_and_flush_failure():
    from ledger.events.codec import OutgoingRecord

    record = OutgoingRecord("t", b"k", b"v", [])

    class Silent(FakeProducer):
        def poll(self, timeout=0):
            return 0

        def flush(self, timeout=-1):
            raise RuntimeError("flush failed")

    with pytest.raises(kafka_mod.PublishError, match="no acknowledgement"):
        kafka_mod.SyncPublisher(Silent(), 0.05).publish(record)
    with pytest.raises(kafka_mod.PublishError, match="delivery to t failed"):
        kafka_mod.SyncPublisher(FakeProducer(mode="down"), 1.0).publish(record)
    with pytest.raises(kafka_mod.PublishError, match="queue full"):
        kafka_mod.SyncPublisher(FakeProducer(mode="buffer_full"), 1.0).publish(record)
    assert kafka_mod.SyncPublisher(Silent(), 1.0).close() == -1


def test_schema_registry_errors(tmp_path):
    with pytest.raises(SchemaError, match="no event schemas found"):
        SchemaRegistry(tmp_path)
    (tmp_path / "notes.json").write_text("{}")
    (tmp_path / "thing.v1.json").write_text(json.dumps({"type": "object", "required": ["id"]}))
    reg = SchemaRegistry(tmp_path)
    assert reg.names() == ["thing"] and reg.versions("thing") == [1] and reg.latest("thing") == 1
    with pytest.raises(SchemaError, match="no schema named 'other'"):
        reg.latest("other")
    with pytest.raises(SchemaError, match="no schema for thing v2"):
        reg.validate("thing", 2, {})
    with pytest.raises(SchemaError, match=r"thing v1 invalid at \(root\)"):
        reg.validate("thing", 1, {})


def test_entry_points_print_usage(monkeypatch, capsys):
    for module in ("ledger.demo", "ledger.relay", "ledger.consumer", "ledger.migrate"):
        monkeypatch.setattr(sys, "argv", [module, "--help"])
        with pytest.raises(SystemExit) as exc:
            runpy.run_module(module, run_name="__main__", alter_sys=False)
        assert exc.value.code == 0
        assert "usage:" in capsys.readouterr().out
