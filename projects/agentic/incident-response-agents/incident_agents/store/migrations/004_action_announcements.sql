-- When action.executed was acknowledged by the broker. The outcome and the audit entry are written
-- in one transaction with announced_at NULL; the event follows, and a row that stays NULL (crash,
-- broker down) is announced by the recovery loop. Existing rows, and rows written by the previous
-- version while it still runs, take the default: that version publishes the event itself.
-- An outcome of 'started' is a claim: the action is about to run, and never runs a second time.
SET LOCAL lock_timeout = '5s';
ALTER TABLE actions ADD COLUMN announced_at timestamptz DEFAULT now();
CREATE INDEX actions_unannounced_idx ON actions (executed_at) WHERE announced_at IS NULL;
