-- A second gap in V1: a ledger transaction with no postings at all was never checked, because the balance trigger
-- fires on postings only. Not in V4, see there.
--
-- Author: Animesh Kumar Dubey

CREATE FUNCTION ledger_check_transaction_has_postings() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    posting_count integer;
BEGIN
    SELECT count(*) INTO posting_count FROM postings WHERE transaction_id = NEW.id;
    IF posting_count < 2 THEN
        RAISE EXCEPTION 'ledger transaction % has % posting(s), needs at least 2', NEW.id, posting_count
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER ledger_transactions_have_postings
    AFTER INSERT ON ledger_transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_transaction_has_postings();
