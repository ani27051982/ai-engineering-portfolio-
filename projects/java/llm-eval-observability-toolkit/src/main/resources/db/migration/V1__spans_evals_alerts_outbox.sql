-- Spans, evaluator results, alerts, offline run reports and the transactional outbox.
-- Author: Animesh Kumar Dubey
--
-- spans is a plain table with indexes, not a table partitioned by day: idempotent ingest needs a unique key on
-- span_id alone, and a partitioned table's unique keys must include the partition column. At this project's
-- volume the end_ns and (route, end_ns) indexes keep window queries fast; retention is a DELETE by end_ns.
-- Times are kept as Unix nanoseconds (bigint) so windows compare exactly the same way as in memory.

CREATE TABLE spans (
    span_id        text PRIMARY KEY,
    trace_id       text NOT NULL,
    parent_span_id text,
    name           text NOT NULL,
    kind           text NOT NULL,
    start_ns       bigint NOT NULL,
    end_ns         bigint NOT NULL,
    status         text NOT NULL,
    app            text,
    route          text,
    model          text,
    input_tokens   bigint NOT NULL DEFAULT 0,
    output_tokens  bigint NOT NULL DEFAULT 0,
    cost_usd       numeric(20, 8),
    received_at    timestamptz NOT NULL,
    span           jsonb NOT NULL
);
CREATE INDEX spans_trace_idx ON spans (trace_id);
CREATE INDEX spans_end_idx ON spans (end_ns);
CREATE INDEX spans_route_end_idx ON spans (route, end_ns);
CREATE INDEX spans_app_end_idx ON spans (app, end_ns);

CREATE TABLE eval_results (
    span_id      text NOT NULL,
    evaluator    text NOT NULL,
    trace_id     text NOT NULL,
    passed       boolean NOT NULL,
    score        double precision,
    reason       text NOT NULL,
    app          text,
    route        text,
    model        text,
    span_end_ns  bigint NOT NULL,
    evaluated_at timestamptz NOT NULL,
    PRIMARY KEY (span_id, evaluator)
);
CREATE INDEX eval_results_trace_idx ON eval_results (trace_id);
CREATE INDEX eval_results_end_idx ON eval_results (span_end_ns);

CREATE TABLE alerts (
    alert_id          text PRIMARY KEY,
    rule              text NOT NULL,
    type              text NOT NULL,
    fingerprint       text NOT NULL,
    severity          text NOT NULL,
    state             text NOT NULL CHECK (state IN ('pending', 'firing', 'resolved')),
    value             double precision,
    threshold         double precision NOT NULL,
    labels            jsonb NOT NULL DEFAULT '{}',
    started_at        timestamptz NOT NULL,
    fired_at          timestamptz,
    resolved_at       timestamptz,
    last_evaluated_at timestamptz,
    summary           text NOT NULL
);
-- At most one open (pending or firing) alert per rule, even with two engine replicas.
CREATE UNIQUE INDEX alerts_one_open_per_rule ON alerts (rule) WHERE state IN ('pending', 'firing');
CREATE INDEX alerts_started_idx ON alerts (started_at DESC);

-- Published transitions; the primary key makes recording a transition idempotent.
CREATE TABLE alert_events (
    alert_id text NOT NULL,
    state    text NOT NULL,
    event_at timestamptz NOT NULL,
    PRIMARY KEY (alert_id, state)
);

CREATE TABLE offline_runs (
    run_id     text PRIMARY KEY,
    variant    text,
    dataset    text,
    stored_at  timestamptz NOT NULL DEFAULT now(),
    report     jsonb NOT NULL
);

CREATE TABLE outbox (
    id           bigserial PRIMARY KEY,
    topic        text NOT NULL,
    record_key   text NOT NULL,
    payload      text NOT NULL,
    headers      jsonb NOT NULL DEFAULT '{}',
    created_at   timestamptz NOT NULL,
    published_at timestamptz
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
