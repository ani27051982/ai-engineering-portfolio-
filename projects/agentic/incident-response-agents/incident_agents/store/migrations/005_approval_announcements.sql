-- The same for action.requested. The index on run_id is for recovery, which looks for waiting runs
-- whose approval has been decided.
SET LOCAL lock_timeout = '5s';
ALTER TABLE approvals ADD COLUMN announced_at timestamptz DEFAULT now();
CREATE INDEX approvals_unannounced_idx ON approvals (requested_at) WHERE announced_at IS NULL;
CREATE INDEX approvals_run_idx ON approvals (run_id);
