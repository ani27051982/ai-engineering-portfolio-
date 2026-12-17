-- Accounts, cached balances and the append-only double-entry journal, with the invariants
-- enforced by the database itself: balanced transactions (deferred constraint trigger) and
-- no UPDATE or DELETE of journal rows.
--
-- Author: Animesh Kumar Dubey

CREATE TABLE accounts (
    id          text PRIMARY KEY,
    code        text NOT NULL,
    type        text NOT NULL CHECK (type IN ('ASSET', 'LIABILITY', 'REVENUE', 'EXPENSE', 'EQUITY')),
    currency    char(3) NOT NULL CHECK (currency IN ('USD', 'EUR', 'INR', 'GBP')),
    system      boolean NOT NULL DEFAULT false,
    created_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (code, currency)
);

-- Cached balance per account, updated in the same transaction as the postings. The service
-- locks these rows with SELECT ... FOR UPDATE in account id order before changing them.
CREATE TABLE account_balances (
    account_id  text PRIMARY KEY REFERENCES accounts (id),
    debits      bigint NOT NULL DEFAULT 0 CHECK (debits >= 0),
    credits     bigint NOT NULL DEFAULT 0 CHECK (credits >= 0),
    version     bigint NOT NULL DEFAULT 0,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ledger_transactions (
    id                       text PRIMARY KEY,
    type                     text NOT NULL,
    payment_id               text,
    reverses_transaction_id  text REFERENCES ledger_transactions (id),
    description              text NOT NULL DEFAULT '',
    created_at               timestamptz NOT NULL
);
CREATE INDEX ledger_transactions_payment ON ledger_transactions (payment_id, created_at);

CREATE TABLE postings (
    id              bigserial PRIMARY KEY,
    transaction_id  text NOT NULL REFERENCES ledger_transactions (id),
    account_id      text NOT NULL REFERENCES accounts (id),
    direction       text NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount          bigint NOT NULL CHECK (amount > 0),
    currency        char(3) NOT NULL,
    created_at      timestamptz NOT NULL
);
CREATE INDEX postings_account ON postings (account_id, id);
CREATE INDEX postings_transaction ON postings (transaction_id);

-- Double-entry invariant, checked at COMMIT (deferred) so all postings of a transaction are
-- visible: at least two postings, and per currency the debits equal the credits. It also
-- checks that each posting's currency is its account's currency.
CREATE FUNCTION check_transaction_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    unbalanced record;
    n integer;
BEGIN
    SELECT count(*) INTO n FROM postings WHERE transaction_id = NEW.transaction_id;
    IF n < 2 THEN
        RAISE EXCEPTION 'ledger transaction % has % posting(s); at least 2 are required',
            NEW.transaction_id, n USING ERRCODE = 'check_violation';
    END IF;
    SELECT p.currency,
           sum(CASE WHEN p.direction = 'DEBIT' THEN p.amount ELSE 0 END) AS debits,
           sum(CASE WHEN p.direction = 'CREDIT' THEN p.amount ELSE 0 END) AS credits
      INTO unbalanced
      FROM postings p
     WHERE p.transaction_id = NEW.transaction_id
     GROUP BY p.currency
    HAVING sum(CASE WHEN p.direction = 'DEBIT' THEN p.amount ELSE -p.amount END) <> 0
     LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'ledger transaction % is unbalanced in %: debits % <> credits %',
            NEW.transaction_id, unbalanced.currency, unbalanced.debits, unbalanced.credits
            USING ERRCODE = 'check_violation';
    END IF;
    IF EXISTS (SELECT 1 FROM accounts a WHERE a.id = NEW.account_id AND a.currency <> NEW.currency) THEN
        RAISE EXCEPTION 'posting % currency % does not match its account', NEW.id, NEW.currency
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER postings_balanced
    AFTER INSERT ON postings
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION check_transaction_balanced();

-- Append-only journal: corrections are new (reversal) transactions, never edits.
CREATE FUNCTION reject_journal_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is not allowed', TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'insufficient_privilege';
END;
$$;

CREATE TRIGGER postings_append_only BEFORE UPDATE OR DELETE ON postings
    FOR EACH ROW EXECUTE FUNCTION reject_journal_change();
CREATE TRIGGER ledger_transactions_append_only BEFORE UPDATE OR DELETE ON ledger_transactions
    FOR EACH ROW EXECUTE FUNCTION reject_journal_change();
CREATE TRIGGER postings_no_truncate BEFORE TRUNCATE ON postings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_journal_change();
CREATE TRIGGER ledger_transactions_no_truncate BEFORE TRUNCATE ON ledger_transactions
    FOR EACH STATEMENT EXECUTE FUNCTION reject_journal_change();

-- System accounts per currency. Their id is md5('<code>:<currency>') read as a UUID, the
-- same function the in-memory store uses (ledger.store.memory.system_account_id).
INSERT INTO accounts (id, code, type, currency, system, created_at)
SELECT md5(s.code || ':' || c.currency)::uuid::text, s.code, s.type, c.currency, true,
       '2026-01-01T00:00:00Z'
  FROM (VALUES ('cash:clearing', 'ASSET'),
               ('bank:settlement', 'ASSET'),
               ('revenue:fees', 'REVENUE'),
               ('auth:holds', 'LIABILITY'),
               ('auth:receivable', 'ASSET')) AS s (code, type)
 CROSS JOIN (VALUES ('USD'), ('EUR'), ('INR'), ('GBP')) AS c (currency);

INSERT INTO account_balances (account_id, updated_at)
SELECT id, '2026-01-01T00:00:00Z' FROM accounts WHERE system;
