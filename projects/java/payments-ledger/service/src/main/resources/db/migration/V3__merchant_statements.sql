-- Read model built by the merchant-statements consumer group from payment events: one row per merchant, day
-- and currency. processed_events makes the consumer idempotent by event id: the event id is inserted in the same
-- transaction as the statement update, so a redelivered event changes nothing.
--
-- Author: Animesh Kumar Dubey

CREATE TABLE processed_events (
    consumer_group  text        NOT NULL,
    event_id        uuid        NOT NULL,
    processed_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE merchant_statements (
    merchant_id         text        NOT NULL,
    day                 date        NOT NULL,
    currency            char(3)     NOT NULL,
    authorized_count    integer     NOT NULL DEFAULT 0,
    authorized_amount   bigint      NOT NULL DEFAULT 0,
    captured_count      integer     NOT NULL DEFAULT 0,
    captured_amount     bigint      NOT NULL DEFAULT 0,
    fee_amount          bigint      NOT NULL DEFAULT 0,
    refunded_amount     bigint      NOT NULL DEFAULT 0,
    settled_amount      bigint      NOT NULL DEFAULT 0,
    voided_count        integer     NOT NULL DEFAULT 0,
    failed_count        integer     NOT NULL DEFAULT 0,
    events              integer     NOT NULL DEFAULT 0,
    updated_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (merchant_id, day, currency)
);
