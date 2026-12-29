-- Up Migration
-- The order a credit is for, so one delay is credited once. The version before this one leaves it empty.
SET LOCAL lock_timeout = '10s';
ALTER TABLE commerce.store_credits ADD COLUMN order_id text;
CREATE INDEX store_credits_customer ON commerce.store_credits (customer_id);

-- Down Migration
DROP INDEX IF EXISTS commerce.store_credits_customer;
ALTER TABLE commerce.store_credits DROP COLUMN order_id;
