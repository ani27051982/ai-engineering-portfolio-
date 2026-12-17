-- Audit trail of every question (answered or refused) and the transactional outbox whose rows
-- the relay publishes to Kafka. An audit row and its outbox row are written in one transaction.
-- Author: Animesh Kumar Dubey

CREATE TABLE audit_log (
    request_id      text        PRIMARY KEY CHECK (request_id ~ '^[0-9a-f]{32}$'),
    created_at      timestamptz NOT NULL DEFAULT now(),
    question        text        NOT NULL,                  -- redacted when it held personal data
    question_sha256 text        NOT NULL,
    as_of           date        NOT NULL,
    mode            text        NOT NULL CHECK (mode IN ('hybrid', 'bm25', 'dense')),
    refused         boolean     NOT NULL,
    refusal_reason  text        CHECK (refusal_reason IN ('NO_EVIDENCE', 'OUT_OF_SCOPE',
                                       'REQUIRES_PROFESSIONAL_ADVICE', 'PII_DETECTED', 'UNSUPPORTED_ANSWER')),
    answer          text        NOT NULL,
    latency_ms      double precision NOT NULL,
    record          jsonb       NOT NULL,                  -- citations, retrieved chunks, sentence checks
    CHECK (refused = (refusal_reason IS NOT NULL))
);

CREATE INDEX audit_log_created_idx ON audit_log (created_at DESC);
CREATE INDEX audit_log_refusal_idx ON audit_log (refusal_reason) WHERE refused;

CREATE TABLE outbox (
    id            bigserial   PRIMARY KEY,
    topic         text        NOT NULL,
    key           text        NOT NULL,
    payload       jsonb       NOT NULL,
    headers       jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);

-- the relay only ever scans unpublished rows, in id order
CREATE INDEX outbox_pending_idx ON outbox (id) WHERE published_at IS NULL;
