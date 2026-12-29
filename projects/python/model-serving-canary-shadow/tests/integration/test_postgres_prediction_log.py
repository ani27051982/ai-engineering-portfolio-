# Author: Animesh Kumar Dubey

"""The Postgres prediction log: SQL report, idempotent inserts, the direct writer."""

from __future__ import annotations

import shutil
import threading
import time

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.comparison import PredictionRecord, build_report, rounded
from app.config import GateConfig
from app.db import MIGRATIONS_DIR, make_pool, migrate
from app.gates import evaluate_gates
from app.main import create_app
from app.pg_log import DirectWriter, PostgresPredictionLog, record_to_row
from tests.conftest import MODEL_NAME
from tests.fakes import NanModel

pytestmark = pytest.mark.postgres


def _shadow_traffic(make_client, admin_headers, rows, candidate, n):
    client = make_client()
    r = client.post("/admin/router", json={"candidate_version": candidate, "mode": "shadow"},
                    headers=admin_headers)
    assert r.status_code == 200
    for i in range(n):
        client.post("/predict", json={"features": rows[i % len(rows)], "request_id": f"r-{i}"})
    service = client.app.state.service
    return service, service.log.snapshot()


@pytest.mark.parametrize("candidate", ["v2", "v3", "v4"])  # similar, flipped, broken
def test_sql_report_matches_the_in_memory_report(pg_pool, make_client, admin_headers, rows,
                                                 candidate):
    service, records = _shadow_traffic(make_client, admin_headers, rows, candidate, 60)
    window = service.state.window_id
    expected = build_report(records, "v1", candidate)

    log = PostgresPredictionLog(pg_pool)
    assert log.add_records(records) == len(records)
    actual = log.report(MODEL_NAME, window, "v1", candidate)
    assert rounded(actual) == rounded(expected)  # the sums differ in the last bit
    assert log.report(MODEL_NAME, "another-window", "v1", candidate)["logged_records"] == 0


def test_inserts_are_idempotent(pg_pool, make_client, admin_headers, rows):
    _, records = _shadow_traffic(make_client, admin_headers, rows, "v2", 10)
    log = PostgresPredictionLog(pg_pool)
    rows_in = [record_to_row(r) for r in records]
    assert log.insert_rows(rows_in) == 20
    assert log.insert_rows(rows_in) == 0  # redelivery: nothing new
    assert log.insert_rows(rows_in + rows_in) == 0  # duplicates inside one batch too
    assert log.count(MODEL_NAME, records[0].window_id) == 20


def test_constraints_reject_impossible_rows(pg_pool, make_client, admin_headers, rows):
    _, records = _shadow_traffic(make_client, admin_headers, rows, "v2", 1)
    bad = record_to_row(records[0]) | {"probability": 1.5}
    with pytest.raises(psycopg.IntegrityError):
        PostgresPredictionLog(pg_pool).insert_rows([bad])


def test_direct_writer_batches_in_the_background(pg_pool, make_client, admin_headers, rows):
    _, records = _shadow_traffic(make_client, admin_headers, rows, "v2", 25)
    log = PostgresPredictionLog(pg_pool)
    writer = DirectWriter(log, max_queue=100, batch_size=8, start=False)
    for rec in records + records[:5]:
        writer.add(rec)
    assert writer.flush() == 50
    assert writer.stats() == {"enqueued": 55, "written": 50, "duplicates": 5,
                                   "dropped_queue_full": 0, "dropped_db_error": 0, "queued": 0}

    tiny = DirectWriter(log, max_queue=2, start=False)
    for rec in records[:5]:
        tiny.add(rec)
    assert tiny.stats()["dropped_queue_full"] == 3


@pytest.fixture
def gateway(pg_url, pg_registry, make_settings):
    """One replica that writes its log to Postgres without Kafka."""
    client = TestClient(create_app(make_settings("gw-a", database_url=pg_url)))
    yield client
    client.app.state.service.close()


def _logged(client):
    service = client.app.state.service
    assert service.mirrors.wait(20)
    service.writer.flush()
    return service.writer.stats()


def test_errors_of_returning_callers_are_counted(gateway, admin_headers, rows, monkeypatch):
    """10 callers with 10 requests each; the candidate fails from their second request on."""
    gateway.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
                 headers=admin_headers)
    service = gateway.app.state.service
    score, failing = service._score, set()

    def flaky(version, features):
        if version == "v2" and failing:
            raise RuntimeError("candidate exploded")
        return score(version, features)

    monkeypatch.setattr(service, "_score", flaky)
    for turn in range(10):
        for caller in range(10):
            gateway.post("/predict", json={"features": rows[turn], "request_id": f"c-{caller}"})
        assert service.mirrors.wait(20)
        failing.add(turn)
    stats = _logged(gateway)
    assert (stats["written"], stats["duplicates"]) == (200, 0)
    report = gateway.get("/admin/compare", headers=admin_headers).json()
    v2 = report["versions"]["v2"]
    assert (v2["requests"], v2["errors"], v2["error_rate"]) == (100, 90, 0.9)
    assert report["paired_samples"] == 10
    assert gateway.post("/admin/promote", headers=admin_headers).status_code == 409


def test_the_log_keeps_the_callers_id_beside_the_id_of_the_call(gateway, pg_pool, rows):
    for _ in range(2):
        gateway.post("/predict", json={"features": rows[0], "request_id": "customer-42"})
    _logged(gateway)
    with pg_pool.connection() as conn:
        logged = conn.execute("SELECT request_id, caller_id FROM prediction_log").fetchall()
    assert [caller for _, caller in logged] == ["customer-42"] * 2
    assert len({request for request, _ in logged}) == 2


def test_requests_that_cannot_be_logged_do_not_cost_the_others(gateway, admin_headers, rows):
    gateway.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
                 headers=admin_headers)
    for i in range(50):
        gateway.post("/predict", json={"features": rows[i]})
    bad = [gateway.post("/predict", json={"features": rows[0]},
                        headers={"X-Request-ID": "x" * 201}),
           gateway.post("/predict", json={"features": rows[0], "request_id": "a\x00b"})]
    stats = _logged(gateway)
    assert (stats["written"], stats["dropped_db_error"]) == (100, 0)
    assert [r.status_code for r in bad] == [422, 422]


def test_nan_answers_reach_the_gates_as_errors(gateway, pg_registry, models, admin_headers, rows):
    pg_registry.register(NanModel(models["baseline"]))  # v5
    gateway.post("/admin/router", json={"candidate_version": "v5", "mode": "shadow"},
                 headers=admin_headers)
    for i in range(25):
        gateway.post("/predict", json={"features": rows[i]})
    _logged(gateway)
    report = gateway.get("/admin/compare", headers=admin_headers).json()
    assert report["versions"]["v5"]["errors"] == 25


def _record(i, version="v1", **change):
    return PredictionRecord(**dict(
        request_id=f"r{i}", version=version, role="served", route="shadow", prediction=1,
        probability=0.9, latency_ms=1.0, window_id="w", model_name=MODEL_NAME) | change)


def test_a_row_that_the_table_refuses_is_dropped_alone(pg_pool):
    writer = DirectWriter(PostgresPredictionLog(pg_pool), start=False)
    for i in range(50):
        writer.add(_record(i))
    writer.add(_record(50, probability=float("nan")))
    writer.add(_record(51, request_id="a\x00b"))
    writer.add(_record(52))
    assert writer.flush() == 51
    stats = writer.stats()
    assert (stats["written"], stats["dropped_db_error"], stats["queued"]) == (51, 2, 0)


def test_rows_wait_while_the_database_is_away(pg_pool):
    log = PostgresPredictionLog(pg_pool)
    insert, down = log.insert_rows, [True]

    def insert_rows(rows):
        if down:
            raise psycopg.OperationalError("connection refused")
        return insert(rows)

    log.insert_rows = insert_rows
    writer = DirectWriter(log, start=False)
    for i in range(5):
        writer.add(_record(i))
    assert [writer.flush() for _ in range(5)] == [0] * 5
    assert writer.stats()["dropped_db_error"] == 0
    down.clear()
    writer.add(_record(5))
    assert writer.flush() == 6


@pytest.mark.parametrize("errors, passed", [(300, True), (301, False)])
def test_the_error_gate_sees_the_exact_rate(pg_pool, errors, passed):
    """301 of 30,000 is 1.0033 percent: over the limit, though it reads 0.01 when rounded."""
    log = PostgresPredictionLog(pg_pool)
    failed = dict(prediction=None, probability=None, error="boom")
    log.add_records([_record(i) for i in range(30_000)]
                    + [_record(i, "v2", role="mirror", **(failed if i < errors else {}))
                       for i in range(30_000)])
    result = evaluate_gates(log.report(MODEL_NAME, "w", "v1", "v2"),
                            GateConfig(max_error_rate=0.01))
    assert {c["gate"]: c["passed"] for c in result["checks"]}["max_error_rate"] is passed


def test_the_report_of_a_new_window_does_not_grow_with_the_square_of_the_pairs(pg_pool):
    log = PostgresPredictionLog(pg_pool)
    log.add_records([_record(i, version) for i in range(20_000) for version in ("v1", "v2")])
    start = time.monotonic()  # the table was never analyzed: the planner expects one row
    assert log.report(MODEL_NAME, "w", "v1", "v2")["paired_samples"] == 20_000
    assert time.monotonic() - start < 10  # with a nested loop about a minute


OLD_INSERT = """INSERT INTO prediction_log
    (model_name, window_id, request_id, version, role, route, prediction, probability, latency_ms,
     occurred_at)
    VALUES (%s, %s, %s, 'v1', 'served', 'shadow', 1, 0.9, 1, now())
    ON CONFLICT ON CONSTRAINT prediction_log_once DO NOTHING"""


def test_migration_3_runs_beside_the_previous_version(pg_url, tmp_path):
    """The old consumer keeps writing, and a long reader does not let the migration block it."""
    for name in ("001_model_registry.sql", "002_prediction_log.sql"):
        shutil.copy(MIGRATIONS_DIR / name, tmp_path)
    pool = make_pool(pg_url, max_size=5, statement_timeout_s=20)
    try:
        assert migrate(pool, tmp_path) == ["001_model_registry.sql", "002_prediction_log.sql"]
        with pool.connection() as conn:
            conn.execute(OLD_INSERT, (MODEL_NAME, "w", "customer-42"))
        with pool.connection() as reader:
            reader.execute("SELECT count(*) FROM prediction_log")  # holds a lock until commit
            applied = []
            thread = threading.Thread(target=lambda: applied.append(migrate(pool)))
            thread.start()
            slowest = 0.0
            for i in range(20):
                start = time.monotonic()
                with pool.connection() as conn:
                    conn.execute(OLD_INSERT, (MODEL_NAME, "w", f"during-{i}"))
                slowest = max(slowest, time.monotonic() - start)
                time.sleep(0.1)
            assert not applied  # still waiting, politely
            assert slowest < 2.5  # the migration gives way after 0.5 s
        thread.join(30)
        assert applied == [["003_prediction_log_caller.sql"]]
        log = PostgresPredictionLog(pool)
        with pool.connection() as conn:
            conn.execute(OLD_INSERT, (MODEL_NAME, "w", "after"))
            assert conn.execute("SHOW statement_timeout").fetchone() == ("20s",)
        log.add_records([_record(1, caller_id="customer-42")])
        assert log.report(MODEL_NAME, "w", "v1", None)["versions"]["v1"]["requests"] == 23
    finally:
        pool.close()
