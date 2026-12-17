-- Merchants, payments with their state history and refunds, the transactional outbox and
-- the idempotency keys.
--
-- Author: Animesh Kumar Dubey

CREATE TABLE merchants (
    id          text PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9_-]{1,62}$'),
    name        text NOT NULL,
    fee_bps     integer NOT NULL CHECK (fee_bps BETWEEN 0 AND 10000),
    fee_fixed   bigint NOT NULL CHECK (fee_fixed >= 0),
    created_at  timestamptz NOT NULL
);

CREATE TABLE payments (
    id                 text PRIMARY KEY,
    merchant_id        text NOT NULL REFERENCES merchants (id),
    amount             bigint NOT NULL CHECK (amount > 0),
    currency           char(3) NOT NULL,
    state              text NOT NULL CHECK (state IN ('CREATED', 'AUTHORIZED', 'CAPTURED', 'SETTLED', 'VOIDED',
                                                      'FAILED', 'PARTIALLY_REFUNDED', 'REFUNDED')),
    customer_ref       text NOT NULL DEFAULT '',
    description        text NOT NULL DEFAULT '',
    authorized_amount  bigint NOT NULL DEFAULT 0 CHECK (authorized_amount >= 0),
    captured_amount    bigint NOT NULL DEFAULT 0 CHECK (captured_amount >= 0),
    refunded_amount    bigint NOT NULL DEFAULT 0 CHECK (refunded_amount >= 0),
    fee_amount         bigint NOT NULL DEFAULT 0 CHECK (fee_amount >= 0),
    settled_amount     bigint NOT NULL DEFAULT 0 CHECK (settled_amount >= 0),
    processor_ref      text UNIQUE,
    failure_reason     text,
    settled_at         timestamptz,
    version            bigint NOT NULL DEFAULT 0,
    created_at         timestamptz NOT NULL,
    updated_at         timestamptz NOT NULL,
    CHECK (captured_amount <= authorized_amount),
    CHECK (refunded_amount <= captured_amount)
);
CREATE INDEX payments_state ON payments (state, created_at DESC);
CREATE INDEX payments_merchant ON payments (merchant_id, created_at DESC);
CREATE INDEX payments_unsettled ON payments (created_at) WHERE settled_at IS NULL AND captured_amount > 0;

CREATE TABLE payment_events (
    id                     text PRIMARY KEY,
    payment_id             text NOT NULL REFERENCES payments (id),
    sequence               integer NOT NULL,
    event_type             text NOT NULL,
    from_state             text,
    to_state               text NOT NULL,
    amount                 bigint NOT NULL CHECK (amount >= 0),
    ledger_transaction_id  text REFERENCES ledger_transactions (id),
    occurred_at            timestamptz NOT NULL,
    UNIQUE (payment_id, sequence)
);
CREATE TRIGGER payment_events_append_only BEFORE UPDATE OR DELETE ON payment_events
    FOR EACH ROW EXECUTE FUNCTION reject_journal_change();

CREATE TABLE refunds (
    id                     text PRIMARY KEY,
    payment_id             text NOT NULL REFERENCES payments (id),
    amount                 bigint NOT NULL CHECK (amount > 0),
    reason                 text NOT NULL DEFAULT '',
    ledger_transaction_id  text NOT NULL REFERENCES ledger_transactions (id),
    created_at             timestamptz NOT NULL
);
CREATE INDEX refunds_payment ON refunds (payment_id, created_at);

-- Transactional outbox: written with the state change, relayed to Kafka in id order.
CREATE TABLE outbox (
    id            bigserial PRIMARY KEY,
    event_id      text NOT NULL UNIQUE,
    topic         text NOT NULL,
    key           text NOT NULL,
    event_type    text NOT NULL,
    payload       jsonb NOT NULL,
    headers       jsonb NOT NULL DEFAULT '{}',
    created_at    timestamptz NOT NULL,
    published_at  timestamptz,
    attempts      integer NOT NULL DEFAULT 0,
    last_error    text
);
CREATE INDEX outbox_pending ON outbox (id) WHERE published_at IS NULL;

-- Idempotency keys (24 h). The primary key decides races between concurrent first requests.
CREATE TABLE idempotency_keys (
    scope            text NOT NULL,
    key              text NOT NULL CHECK (length(key) BETWEEN 1 AND 255),
    method           text NOT NULL,
    path             text NOT NULL,
    request_hash     char(64) NOT NULL,
    status           text NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    lock_token       text NOT NULL,
    locked_at        timestamptz NOT NULL,
    response_status  integer,
    response_body    text,
    content_type     text,
    created_at       timestamptz NOT NULL,
    expires_at       timestamptz NOT NULL,
    PRIMARY KEY (scope, key)
);
CREATE INDEX idempotency_keys_expiry ON idempotency_keys (expires_at);
