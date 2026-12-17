# Author: Animesh Kumar Dubey

"""The Postgres prediction log: SQL report, idempotent inserts, the direct writer."""

from __future__ import annotations

import psycopg
import pytest

from app.comparison import build_report
from app.pg_log import DirectWriter, PostgresPredictionLog, record_to_row
from tests.conftest import MODEL_NAME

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
    assert actual == expected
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
