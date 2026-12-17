-- Ledger schema: accounts and cached balances, merchants, payments with their event history, the append-only
-- double-entry journal (ledger_transactions + postings), idempotency keys, the transactional outbox and
-- reconciliation runs. The two invariants that matter most are enforced here as well as in code:
-- every ledger transaction balances per currency (deferred constraint trigger), and postings, ledger transactions
-- and payment events are append-only (triggers reject UPDATE, DELETE and TRUNCATE).
--
-- Author: Animesh Kumar Dubey

CREATE TABLE accounts (
    id          text        PRIMARY KEY,
    code        text        NOT NULL CHECK (length(code) BETWEEN 1 AND 128),
    type        text        NOT NULL CHECK (type IN ('ASSET', 'LIABILITY', 'REVENUE', 'EXPENSE', 'EQUITY')),
    currency    char(3)     NOT NULL CHECK (currency IN ('USD', 'EUR', 'INR', 'GBP')),
    system      boolean     NOT NULL DEFAULT false,
    created_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (code, currency),
    -- Target of the postings foreign key: a posting's currency must be its account's currency.
    UNIQUE (id, currency)
);

-- Cached running totals per account, updated in the same transaction as the postings. Rows are locked with
-- SELECT ... FOR UPDATE in account id order (no deadlocks), and the version is bumped on every write.
CREATE TABLE account_balances (
    account_id    text        PRIMARY KEY REFERENCES accounts (id),
    debit_total   bigint      NOT NULL DEFAULT 0 CHECK (debit_total >= 0),
    credit_total  bigint      NOT NULL DEFAULT 0 CHECK (credit_total >= 0),
    version       bigint      NOT NULL DEFAULT 0,
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE merchants (
    id          text        PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9-]{0,62}$'),
    name        text        NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    fee_bps     integer     NOT NULL CHECK (fee_bps BETWEEN 0 AND 10000),
    fee_fixed   bigint      NOT NULL CHECK (fee_fixed >= 0),
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE payments (
    id                 text        PRIMARY KEY,
    merchant_id        text        NOT NULL REFERENCES merchants (id),
    amount             bigint      NOT NULL CHECK (amount > 0),
    currency           char(3)     NOT NULL CHECK (currency IN ('USD', 'EUR', 'INR', 'GBP')),
    state              text        NOT NULL CHECK (state IN ('CREATED', 'AUTHORIZED', 'CAPTURED', 'SETTLED', 'VOIDED',
                                                             'FAILED', 'PARTIALLY_REFUNDED', 'REFUNDED')),
    authorized_amount  bigint      NOT NULL DEFAULT 0 CHECK (authorized_amount >= 0),
    captured_amount    bigint      NOT NULL DEFAULT 0 CHECK (captured_amount >= 0),
    refunded_amount    bigint      NOT NULL DEFAULT 0 CHECK (refunded_amount >= 0),
    fee_amount         bigint      NOT NULL DEFAULT 0 CHECK (fee_amount >= 0),
    settled_amount     bigint      NOT NULL DEFAULT 0 CHECK (settled_amount >= 0),
    processor_ref      text        UNIQUE,
    customer_ref       text,
    description        text,
    failure_reason     text,
    version            bigint      NOT NULL DEFAULT 0,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    CHECK (authorized_amount <= amount),
    CHECK (captured_amount <= authorized_amount),
    CHECK (refunded_amount <= captured_amount)
);
CREATE INDEX payments_merchant_created_idx ON payments (merchant_id, created_at DESC);
CREATE INDEX payments_state_created_idx ON payments (state, created_at DESC);

CREATE TABLE payment_events (
    id                     uuid        PRIMARY KEY,
    payment_id             text        NOT NULL REFERENCES payments (id),
    seq                    integer     NOT NULL CHECK (seq >= 1),
    from_state             text,
    to_state               text        NOT NULL,
    amount                 bigint      NOT NULL CHECK (amount >= 0),
    ledger_transaction_id  text,
    reason                 text,
    created_at             timestamptz NOT NULL DEFAULT now(),
    UNIQUE (payment_id, seq)
);

CREATE TABLE ledger_transactions (
    id           text        PRIMARY KEY,
    seq          bigserial   UNIQUE,
    type         text        NOT NULL CHECK (type IN ('AUTHORIZATION', 'VOID', 'CAPTURE', 'REFUND', 'SETTLEMENT',
                                                      'FAILURE', 'MANUAL', 'REVERSAL')),
    payment_id   text        REFERENCES payments (id),
    description  text,
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ledger_transactions_payment_idx ON ledger_transactions (payment_id) WHERE payment_id IS NOT NULL;

CREATE TABLE postings (
    id              bigserial   PRIMARY KEY,
    transaction_id  text        NOT NULL REFERENCES ledger_transactions (id),
    account_id      text        NOT NULL,
    currency        char(3)     NOT NULL,
    direction       text        NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount          bigint      NOT NULL CHECK (amount > 0),
    created_at      timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (account_id, currency) REFERENCES accounts (id, currency)
);
CREATE INDEX postings_account_idx ON postings (account_id, id DESC);
CREATE INDEX postings_transaction_idx ON postings (transaction_id);

-- Double-entry invariant. Deferred to commit, so the postings of one ledger transaction can be inserted one by
-- one; at commit each transaction must have at least two postings and, per currency, debits equal to credits.
CREATE FUNCTION ledger_check_transaction_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    posting_count integer;
    unbalanced    record;
BEGIN
    SELECT count(*) INTO posting_count FROM postings WHERE transaction_id = NEW.transaction_id;
    IF posting_count < 2 THEN
        RAISE EXCEPTION 'ledger transaction % has % posting(s), needs at least 2', NEW.transaction_id, posting_count
            USING ERRCODE = 'check_violation';
    END IF;
    SELECT currency,
           sum(amount) FILTER (WHERE direction = 'DEBIT')  AS debits,
           sum(amount) FILTER (WHERE direction = 'CREDIT') AS credits
      INTO unbalanced
      FROM postings
     WHERE transaction_id = NEW.transaction_id
     GROUP BY currency
    HAVING coalesce(sum(amount) FILTER (WHERE direction = 'DEBIT'), 0)
        <> coalesce(sum(amount) FILTER (WHERE direction = 'CREDIT'), 0)
     LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'ledger transaction % does not balance in %: debits %, credits %', NEW.transaction_id,
            unbalanced.currency, coalesce(unbalanced.debits, 0), coalesce(unbalanced.credits, 0)
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER postings_balanced
    AFTER INSERT ON postings
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_transaction_balanced();

-- Append-only: corrections are new (reversal) transactions, never edits.
CREATE FUNCTION ledger_reject_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is not allowed', TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'insufficient_privilege';
END;
$$;

CREATE TRIGGER postings_append_only BEFORE UPDATE OR DELETE ON postings
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER postings_no_truncate BEFORE TRUNCATE ON postings
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER ledger_transactions_append_only BEFORE UPDATE OR DELETE ON ledger_transactions
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER ledger_transactions_no_truncate BEFORE TRUNCATE ON ledger_transactions
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER payment_events_append_only BEFORE UPDATE OR DELETE ON payment_events
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();

-- Idempotency keys, scoped per merchant (or "_platform" for platform-level calls). The primary key decides
-- which of several concurrent first requests runs; the others see IN_PROGRESS or the stored response.
CREATE TABLE idempotency_keys (
    scope            text        NOT NULL,
    idem_key         text        NOT NULL CHECK (length(idem_key) BETWEEN 1 AND 255),
    method           text        NOT NULL,
    path             text        NOT NULL,
    request_hash     char(64)    NOT NULL,
    status           text        NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    response_status  integer,
    response_body    text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    -- Fencing token: a request whose IN_PROGRESS row was taken over after the lock timeout can no longer
    -- complete it, so the stale request rolls back instead of writing a second result.
    lock_token       text        NOT NULL,
    locked_at        timestamptz NOT NULL DEFAULT now(),
    expires_at       timestamptz NOT NULL,
    PRIMARY KEY (scope, idem_key),
    CHECK ((status = 'COMPLETED') = (response_status IS NOT NULL))
);
CREATE INDEX idempotency_keys_expires_idx ON idempotency_keys (expires_at);

CREATE TABLE outbox (
    id             bigserial   PRIMARY KEY,
    event_id       uuid        NOT NULL UNIQUE,
    topic          text        NOT NULL,
    event_type     text        NOT NULL,
    partition_key  text        NOT NULL,
    payload        jsonb       NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    published_at   timestamptz,
    attempts       integer     NOT NULL DEFAULT 0,
    last_error     text
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;

-- One row per settlement file ever processed. The unique file hash makes a re-run return the stored report.
CREATE TABLE reconciliations (
    id           text        PRIMARY KEY,
    file_sha256  char(64)    NOT NULL UNIQUE,
    file_name    text,
    rows_in_file integer     NOT NULL,
    report       jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);
