-- Read model built by the answers.v1 consumer: refusal and answer counts per document and per
-- refusal reason, plus the event ids already applied (the consumer's idempotency record).
-- Author: Animesh Kumar Dubey

CREATE TABLE processed_events (
    event_id      text        PRIMARY KEY,
    processed_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE document_stats (
    doc_id          text        PRIMARY KEY,
    answers_citing  bigint      NOT NULL DEFAULT 0 CHECK (answers_citing >= 0),
    retrieved_top1  bigint      NOT NULL DEFAULT 0 CHECK (retrieved_top1 >= 0),
    refusals_top1   bigint      NOT NULL DEFAULT 0 CHECK (refusals_top1 >= 0),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE refusal_stats (
    reason      text    PRIMARY KEY,
    refusals    bigint  NOT NULL DEFAULT 0
);
