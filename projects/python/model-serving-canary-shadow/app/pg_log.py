# Author: Animesh Kumar Dubey

"""The prediction log in PostgreSQL, and the comparison report computed in SQL.

Every replica's records land in one ``prediction_log`` table, either through Kafka (the
``app.log_consumer`` group writes them) or, without Kafka, through ``DirectWriter``, a
background batch writer inside the gateway. Inserts are idempotent: the table is unique
on (model_name, window_id, request_id, version) and inserts use ON CONFLICT DO NOTHING,
so a redelivered event changes nothing.

``PostgresPredictionLog.report`` returns the same shape as ``comparison.build_report``.
Percentiles use ``percentile_cont``, which interpolates linearly like numpy's default,
so both implementations agree on the same records (a test checks this).
"""

from __future__ import annotations

import logging
import queue
import threading
import uuid
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any

from .comparison import PredictionRecord

logger = logging.getLogger(__name__)

COLUMNS = (
    "model_name", "window_id", "request_id", "version", "role", "route", "prediction",
    "probability", "latency_ms", "error", "event_id", "replica", "occurred_at",
)
_TYPES = (
    "text", "text", "text", "text", "text", "text", "integer", "float8", "float8", "text",
    "uuid", "text", "timestamptz",
)

_INSERT = (
    f"INSERT INTO prediction_log ({', '.join(COLUMNS)}) "
    f"SELECT * FROM unnest({', '.join(f'%s::{t}[]' for t in _TYPES)}) "
    "ON CONFLICT ON CONSTRAINT prediction_log_once DO NOTHING"
)


def record_to_row(record: PredictionRecord, event_id: str | None = None) -> dict[str, Any]:
    return {
        "model_name": record.model_name,
        "window_id": record.window_id,
        "request_id": record.request_id,
        "version": record.version,
        "role": record.role,
        "route": record.route,
        "prediction": record.prediction,
        "probability": record.probability,
        "latency_ms": record.latency_ms,
        "error": record.error,
        "event_id": event_id or str(uuid.uuid4()),
        "replica": record.replica or None,
        "occurred_at": datetime.fromtimestamp(record.ts, timezone.utc),
    }


def event_to_row(payload: dict[str, Any]) -> dict[str, Any]:
    """A validated prediction.logged payload as a prediction_log row."""
    row = {c: payload.get(c) for c in COLUMNS if c != "occurred_at"}
    row["occurred_at"] = datetime.fromisoformat(payload["occurred_at"].replace("Z", "+00:00"))
    return row


def _r(value: Any, digits: int) -> float | None:
    return None if value is None else round(float(value), digits)


class PostgresPredictionLog:
    def __init__(self, pool: Any) -> None:
        self.pool = pool

    def insert_rows(self, rows: list[dict[str, Any]], conn: Any = None) -> int:
        """Insert rows in one statement; returns how many were new (the rest were
        already there). Runs in ``conn``'s transaction when one is given."""
        if not rows:
            return 0
        params = [[row.get(c) for row in rows] for c in COLUMNS]
        if conn is not None:
            return conn.execute(_INSERT, params).rowcount
        with self.pool.connection() as own:
            return own.execute(_INSERT, params).rowcount

    def add_records(self, records: Iterable[PredictionRecord]) -> int:
        return self.insert_rows([record_to_row(r) for r in records])

    def count(self, model_name: str, window_id: str) -> int:
        with self.pool.connection() as conn:
            return conn.execute(
                "SELECT count(*) FROM prediction_log WHERE model_name = %s AND window_id = %s",
                (model_name, window_id),
            ).fetchone()[0]

    def report(self, model_name: str, window_id: str, production: str | None,
               candidate: str | None) -> dict[str, Any]:
        versions_wanted = [v for v in (production, candidate) if v]
        with self.pool.connection() as conn:
            logged = conn.execute(
                "SELECT count(*) FROM prediction_log WHERE model_name = %s AND window_id = %s",
                (model_name, window_id),
            ).fetchone()[0]
            rows = conn.execute(
                """SELECT version,
                          count(*),
                          count(*) FILTER (WHERE role = 'served'),
                          count(*) FILTER (WHERE role = 'mirror'),
                          count(*) FILTER (WHERE error IS NOT NULL),
                          percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms)
                              FILTER (WHERE error IS NULL),
                          percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)
                              FILTER (WHERE error IS NULL)
                     FROM prediction_log
                    WHERE model_name = %s AND window_id = %s AND version = ANY(%s)
                    GROUP BY version""",
                (model_name, window_id, versions_wanted),
            ).fetchall()
            paired = (0, None, None)
            if production and candidate:
                paired = conn.execute(
                    """SELECT count(*),
                              avg((p.prediction = c.prediction)::int)::float8,
                              avg(abs(p.probability - c.probability))
                         FROM prediction_log p
                         JOIN prediction_log c
                           ON c.model_name = p.model_name
                          AND c.window_id = p.window_id
                          AND c.request_id = p.request_id
                        WHERE p.model_name = %s AND p.window_id = %s
                          AND p.version = %s AND c.version = %s
                          AND p.error IS NULL AND c.error IS NULL""",
                    (model_name, window_id, production, candidate),
                ).fetchone()

        empty = {"requests": 0, "served": 0, "mirrored": 0, "errors": 0, "error_rate": 0.0,
                 "latency_ms": {"p50": None, "p95": None}}
        by_version: dict[str, dict[str, Any]] = {}
        for version, total, served, mirrored, errors, p50, p95 in rows:
            by_version[version] = {
                "requests": total,
                "served": served,
                "mirrored": mirrored,
                "errors": errors,
                "error_rate": round(errors / total, 4) if total else 0.0,
                "latency_ms": {"p50": _r(p50, 3), "p95": _r(p95, 3)},
            }
        n_paired, agreement, delta = paired
        return {
            "production_version": production,
            "candidate_version": candidate,
            "logged_records": logged,
            "paired_samples": n_paired,
            "agreement_rate": _r(agreement, 4) if n_paired else None,
            "mean_probability_delta": _r(delta, 4) if n_paired else None,
            "versions": {v: by_version.get(v, dict(empty)) for v in versions_wanted},
        }


class DirectWriter:
    """Postgres log writer for deployments without Kafka.

    ``add`` puts the record on a bounded queue and returns at once; a background thread
    inserts batches. A full queue drops the record and counts it, and a failed batch is
    retried once and then dropped and counted, so a slow or absent database never slows
    down or fails a prediction. Kafka is the durable path; this one is best effort.
    """

    def __init__(self, log: PostgresPredictionLog, max_queue: int = 10_000,
                 batch_size: int = 500, interval_s: float = 0.2, start: bool = True) -> None:
        self.log = log
        self.batch_size = batch_size
        self.interval_s = interval_s
        self._queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=max_queue)
        self._lock = threading.Lock()
        self.counts = {"enqueued": 0, "written": 0, "duplicates": 0, "dropped_queue_full": 0,
                       "dropped_db_error": 0}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        if start:
            self._thread = threading.Thread(target=self._loop, name="pg-log-writer", daemon=True)
            self._thread.start()

    def _inc(self, name: str, n: int = 1) -> None:
        with self._lock:
            self.counts[name] += n

    def add(self, record: PredictionRecord) -> None:
        try:
            self._queue.put_nowait(record_to_row(record))
        except queue.Full:
            self._inc("dropped_queue_full")
            return
        self._inc("enqueued")

    def _drain(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        while len(rows) < self.batch_size:
            try:
                rows.append(self._queue.get_nowait())
            except queue.Empty:
                break
        return rows

    def flush(self) -> int:
        """Write everything queued now; returns rows inserted."""
        inserted = 0
        while True:
            rows = self._drain()
            if not rows:
                return inserted
            for attempt in (1, 2):
                try:
                    n = self.log.insert_rows(rows)
                except Exception as exc:  # noqa: BLE001 - never surface to callers
                    if attempt == 2:
                        self._inc("dropped_db_error", len(rows))
                        logger.warning("dropped %d prediction log rows: %s", len(rows), exc)
                    continue
                inserted += n
                self._inc("written", n)
                self._inc("duplicates", len(rows) - n)
                break

    def _loop(self) -> None:
        while not self._stop.wait(self.interval_s):
            self.flush()

    def stats(self) -> dict[str, int]:
        with self._lock:
            out = dict(self.counts)
        out["queued"] = self._queue.qsize()
        return out

    def close(self, timeout_s: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout_s)
        self.flush()
