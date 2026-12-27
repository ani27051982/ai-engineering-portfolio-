-- A gap in the database's own guarantees (V1): payment_events could be emptied with TRUNCATE.
--
-- One table per migration here and in V5: each trigger takes a lock that blocks writers until its migration commits.
-- With both locks in one transaction the migration deadlocks with the payments the old replicas still write.
--
-- Author: Animesh Kumar Dubey

CREATE TRIGGER payment_events_no_truncate BEFORE TRUNCATE ON payment_events
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();
