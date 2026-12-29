-- Up Migration
-- Credits written so far get their order from the action that applied them.
UPDATE commerce.store_credits c SET order_id = upper(a.args ->> 'order_id')
FROM actions a
WHERE a.idempotency_key = c.idempotency_key AND c.order_id IS NULL AND a.args ->> 'order_id' IS NOT NULL;

-- Down Migration
SELECT 1;
