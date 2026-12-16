-- System of record for the decisioning service (postgres profile / DATABASE_URL).
-- A decision, its review case (REVIEW only) and its outbox event are inserted in one transaction.

CREATE TABLE decisions (
    transaction_id    text PRIMARY KEY,
    -- Insertion order; replay walks the table in this order.
    seq               bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    account_id        text           NOT NULL,
    amount            numeric(14, 2) NOT NULL CHECK (amount > 0),
    currency          char(3)        NOT NULL,
    merchant_category text           NOT NULL,
    country           char(2)        NOT NULL,
    device_id         text           NOT NULL,
    event_time        timestamptz    NOT NULL,
    decision          text           NOT NULL CHECK (decision IN ('APPROVE', 'REVIEW', 'DECLINE')),
    score             double precision CHECK (score IS NULL OR (score >= 0 AND score <= 1)),
    reasons           text[]         NOT NULL DEFAULT '{}',
    fallback_used     boolean        NOT NULL,
    model_version     text           NOT NULL,
    latency_ms        double precision NOT NULL,
    decided_at        timestamptz    NOT NULL
);

-- Account history lookups (analytics, per account replay) in event time.
CREATE INDEX decisions_account_time_idx ON decisions (account_id, event_time);

CREATE TABLE review_cases (
    transaction_id text PRIMARY KEY REFERENCES decisions (transaction_id),
    account_id     text           NOT NULL,
    amount         numeric(14, 2) NOT NULL,
    currency       char(3)        NOT NULL,
    score          double precision,
    reasons        text[]         NOT NULL DEFAULT '{}',
    created_at     timestamptz    NOT NULL,
    status         text           NOT NULL CHECK (status IN ('PENDING', 'RESOLVED')),
    outcome        text CHECK (outcome IN ('APPROVE', 'DECLINE')),
    note           text CHECK (length(note) <= 500),
    resolved_at    timestamptz,
    CHECK ((status = 'PENDING' AND outcome IS NULL AND resolved_at IS NULL)
        OR (status = 'RESOLVED' AND outcome IS NOT NULL AND resolved_at IS NOT NULL))
);

-- The analyst queue: oldest pending first. Partial, so resolved cases do not bloat it.
CREATE INDEX review_cases_pending_idx ON review_cases (created_at, transaction_id) WHERE status = 'PENDING';

-- Transactional outbox. The relay publishes rows in id order to Kafka and stamps published_at.
CREATE TABLE outbox (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id       uuid        NOT NULL UNIQUE,
    event_type     text        NOT NULL CHECK (event_type IN ('DECISION', 'REVIEW_RESOLVED')),
    transaction_id text        NOT NULL,
    partition_key  text        NOT NULL,
    payload        jsonb       NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    published_at   timestamptz,
    attempts       integer     NOT NULL DEFAULT 0,
    last_error     text
);

-- What the relay scans: only unpublished rows, in id order.
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
-- Retention purge of published rows.
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;
