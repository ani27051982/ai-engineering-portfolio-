-- Evaluator results (one per span and evaluator), alerts with their published transitions,
-- and offline run reports.
--
-- Author: Animesh Kumar Dubey
CREATE TABLE IF NOT EXISTS eval_results (
    span_id       CHAR(16) NOT NULL,
    evaluator     TEXT NOT NULL,
    trace_id      CHAR(32) NOT NULL,
    passed        BOOLEAN NOT NULL,
    score         DOUBLE PRECISION,
    reason        TEXT NOT NULL,
    app           TEXT,
    route         TEXT,
    model         TEXT,
    span_end_ns   BIGINT NOT NULL,
    evaluated_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (span_id, evaluator)
);
CREATE INDEX IF NOT EXISTS eval_results_end_idx ON eval_results (evaluator, span_end_ns);
CREATE INDEX IF NOT EXISTS eval_results_trace_idx ON eval_results (trace_id);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id           CHAR(32) PRIMARY KEY,
    rule               TEXT NOT NULL,
    type               TEXT NOT NULL,
    fingerprint        TEXT NOT NULL,
    severity           TEXT NOT NULL,
    state              TEXT NOT NULL CHECK (state IN ('pending', 'firing', 'resolved')),
    value              DOUBLE PRECISION,
    threshold          DOUBLE PRECISION NOT NULL,
    labels             JSONB NOT NULL DEFAULT '{}'::jsonb,
    started_at         TIMESTAMPTZ NOT NULL,
    fired_at           TIMESTAMPTZ,
    resolved_at        TIMESTAMPTZ,
    last_evaluated_at  TIMESTAMPTZ NOT NULL,
    summary            TEXT NOT NULL
);
-- At most one open (pending or firing) alert per rule, enforced by the database.
CREATE UNIQUE INDEX IF NOT EXISTS alerts_one_open_per_rule ON alerts (rule) WHERE state IN ('pending', 'firing');
CREATE INDEX IF NOT EXISTS alerts_started_idx ON alerts (started_at DESC);

CREATE TABLE IF NOT EXISTS alert_events (
    alert_id   CHAR(32) NOT NULL,
    state      TEXT NOT NULL,
    event_at   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (alert_id, state)
);

CREATE TABLE IF NOT EXISTS offline_runs (
    run_id      TEXT PRIMARY KEY,
    created_at  TIMESTAMPTZ NOT NULL,
    report      JSONB NOT NULL
);
