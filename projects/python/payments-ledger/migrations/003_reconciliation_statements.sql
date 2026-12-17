-- Reconciliation runs (one per settlement file hash) and the merchant daily statement
-- projection built by the Kafka consumer, deduplicated by event id.
--
-- Author: Animesh Kumar Dubey

CREATE TABLE reconciliations (
    id           text PRIMARY KEY,
    file_sha256  char(64) NOT NULL UNIQUE,
    created_at   timestamptz NOT NULL,
    -- The report exactly as first returned (text, not jsonb, so key order is preserved and a
    -- replay is byte for byte the same).
    report       text NOT NULL
);

CREATE TABLE merchant_statements (
    merchant_id        text NOT NULL,
    currency           char(3) NOT NULL,
    day                date NOT NULL,
    events             integer NOT NULL DEFAULT 0,
    payments_captured  integer NOT NULL DEFAULT 0,
    captured_amount    bigint NOT NULL DEFAULT 0,
    fees               bigint NOT NULL DEFAULT 0,
    refunded_amount    bigint NOT NULL DEFAULT 0,
    settled_amount     bigint NOT NULL DEFAULT 0,
    updated_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (merchant_id, currency, day)
);

-- Consumer dedupe: an event id is applied at most once per consumer group.
CREATE TABLE processed_events (
    consumer_group  text NOT NULL,
    event_id        text NOT NULL,
    processed_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);
