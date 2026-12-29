-- Up Migration
-- settled_at: the decision has been carried out completely (payment, message, conversation). A decision
-- without it was interrupted and is finished later. failure: why an approved action did not run.
SET LOCAL lock_timeout = '10s';
ALTER TABLE approvals ADD COLUMN settled_at timestamptz, ADD COLUMN failure text;
-- Decisions made so far are settled, except those that stopped before the action ran.
UPDATE approvals p SET settled_at = p.decided_at
FROM actions a
WHERE a.id = p.action_id AND p.status <> 'pending' AND a.status <> 'pending_approval';
CREATE INDEX approvals_unsettled ON approvals (decided_at) WHERE status <> 'pending' AND settled_at IS NULL;

-- Down Migration
DROP INDEX IF EXISTS approvals_unsettled;
ALTER TABLE approvals DROP COLUMN settled_at, DROP COLUMN failure;
