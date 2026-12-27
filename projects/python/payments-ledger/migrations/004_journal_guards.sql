-- A gap in the database's own guards: a ledger transaction with no postings at all (the
-- balance trigger of 001 sits on postings, so it never ran for one). Existing rows are not
-- changed. A trigger locks its table against writes until the commit, and payments write
-- ledger_transactions and payment_events in both orders, so the other table has a file, and
-- with it a transaction, of its own (005): one that locked both could deadlock with them.
--
-- Author: Animesh Kumar Dubey

CREATE FUNCTION check_transaction_has_postings() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM postings WHERE transaction_id = NEW.id) THEN
        RAISE EXCEPTION 'ledger transaction % has 0 posting(s); at least 2 are required', NEW.id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER ledger_transactions_have_postings
    AFTER INSERT ON ledger_transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION check_transaction_has_postings();
