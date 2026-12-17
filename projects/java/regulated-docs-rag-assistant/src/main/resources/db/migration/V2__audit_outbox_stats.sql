-- Audit trail of every question, the transactional outbox for answer events, and the per-document answer
-- statistics the Kafka consumer maintains (idempotent through processed_events).
-- Author: Animesh Kumar Dubey
CREATE TABLE audit_log (
    request_id      TEXT        PRIMARY KEY,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Redacted when the question contained personal data; the clear text is never stored.
    question        TEXT        NOT NULL,
    question_redacted BOOLEAN   NOT NULL DEFAULT false,
    as_of           DATE        NOT NULL,
    mode            TEXT        NOT NULL,
    retrieved       JSONB       NOT NULL,
    answer          TEXT        NOT NULL,
    citations       JSONB       NOT NULL,
    refused         BOOLEAN     NOT NULL,
    refusal_reason  TEXT,
    detail          TEXT,
    generator       TEXT        NOT NULL,
    corpus_version  TEXT        NOT NULL,
    latency_ms      DOUBLE PRECISION NOT NULL,
    cached          BOOLEAN     NOT NULL DEFAULT false
);
CREATE INDEX audit_log_created ON audit_log (created_at DESC);
CREATE INDEX audit_log_refusal ON audit_log (refusal_reason) WHERE refused;

-- Written in the same transaction as the audit row, so the event exists if and only if the audit does.
CREATE TABLE outbox (
    id              BIGSERIAL   PRIMARY KEY,
    topic           TEXT        NOT NULL,
    event_key       TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE processed_events (
    event_id        TEXT        PRIMARY KEY,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE doc_answer_stats (
    doc_id          TEXT        NOT NULL,
    version         TEXT        NOT NULL,
    retrieved       BIGINT      NOT NULL DEFAULT 0,
    cited           BIGINT      NOT NULL DEFAULT 0,
    answered        BIGINT      NOT NULL DEFAULT 0,
    refused         BIGINT      NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (doc_id, version)
);

CREATE TABLE refusal_stats (
    reason          TEXT        PRIMARY KEY,
    total           BIGINT      NOT NULL DEFAULT 0
);
