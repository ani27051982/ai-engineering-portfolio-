-- Written by the fraud-review-notifier consumer group from fraud.decisions events.

-- Consumer-side idempotency: one row per (consumer group, event id), inserted in the same transaction as the
-- projection change, so a redelivered event is detected and skipped.
CREATE TABLE processed_events (
    consumer_group text        NOT NULL,
    event_id       uuid        NOT NULL,
    processed_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE case_notifications (
    transaction_id text PRIMARY KEY,
    account_id     text        NOT NULL,
    status         text        NOT NULL CHECK (status IN ('OPEN', 'CLOSED')),
    score          double precision,
    reasons        text[]      NOT NULL DEFAULT '{}',
    opened_at      timestamptz,
    outcome        text CHECK (outcome IN ('APPROVE', 'DECLINE')),
    closed_at      timestamptz,
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX case_notifications_open_idx ON case_notifications (opened_at) WHERE status = 'OPEN';
