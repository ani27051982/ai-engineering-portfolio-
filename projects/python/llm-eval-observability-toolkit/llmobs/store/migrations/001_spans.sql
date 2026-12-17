-- Spans as accepted by POST /v1/traces, one row per span_id (the idempotency key).
-- A plain table with indexes on end time per route, model and app: the aggregation and alert
-- queries are all "llm spans whose end time is in (start, end]". At higher volume this table
-- would be range-partitioned by day on end_time; see the README.
--
-- Author: Animesh Kumar Dubey
CREATE TABLE IF NOT EXISTS spans (
    span_id         CHAR(16) PRIMARY KEY,
    trace_id        CHAR(32) NOT NULL,
    parent_span_id  CHAR(16),
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL,
    start_ns        BIGINT NOT NULL,
    end_ns          BIGINT NOT NULL,
    duration_ms     DOUBLE PRECISION NOT NULL,
    status          TEXT NOT NULL,
    status_message  TEXT,
    app             TEXT,
    route           TEXT,
    model           TEXT,
    input_tokens    INTEGER,
    output_tokens   INTEGER,
    cost_usd        NUMERIC(18, 8),
    attributes      JSONB NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS spans_trace_idx ON spans (trace_id);
CREATE INDEX IF NOT EXISTS spans_llm_end_idx ON spans (end_ns) WHERE kind = 'llm';
CREATE INDEX IF NOT EXISTS spans_route_end_idx ON spans (route, end_ns) WHERE kind = 'llm';
CREATE INDEX IF NOT EXISTS spans_app_end_idx ON spans (app, end_ns) WHERE kind = 'llm';
CREATE INDEX IF NOT EXISTS spans_model_end_idx ON spans (model, end_ns) WHERE kind = 'llm';
CREATE INDEX IF NOT EXISTS spans_root_start_idx ON spans (start_ns DESC) WHERE parent_span_id IS NULL;
