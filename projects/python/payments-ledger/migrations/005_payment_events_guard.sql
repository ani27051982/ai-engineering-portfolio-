-- The append-only payment_events also refuses TRUNCATE. On its own, so that this transaction
-- locks one table only (see 004).
--
-- Author: Animesh Kumar Dubey

CREATE TRIGGER payment_events_no_truncate BEFORE TRUNCATE ON payment_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_journal_change();
