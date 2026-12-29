-- Up Migration
-- An action is "executing" from the moment it is allowed until its result is recorded, so "executed"
-- always means that the money moved (or the return exists). The wider check needs no scan of the old
-- rows, which all pass it.
SET LOCAL lock_timeout = '10s';
ALTER TABLE actions DROP CONSTRAINT actions_status_check;
ALTER TABLE actions ADD CONSTRAINT actions_status_check
  CHECK (status IN ('executing', 'executed', 'pending_approval', 'denied', 'rejected')) NOT VALID;

-- The maintenance pass looks for these every few seconds; there are normally none.
CREATE INDEX actions_unfinished ON actions (created_at)
  WHERE approval_id IS NULL AND (status = 'executing' OR (status = 'executed' AND (result IS NULL OR executed_at IS NULL)));

-- Down Migration
DROP INDEX IF EXISTS actions_unfinished;
UPDATE actions SET status = 'denied' WHERE status = 'executing';
ALTER TABLE actions DROP CONSTRAINT actions_status_check;
ALTER TABLE actions ADD CONSTRAINT actions_status_check
  CHECK (status IN ('executed', 'pending_approval', 'denied', 'rejected'));
