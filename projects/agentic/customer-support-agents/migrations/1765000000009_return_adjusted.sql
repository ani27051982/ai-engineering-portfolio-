-- Up Migration
-- The part of the order's price adjustments that a return's units had already received when they went
-- into the return. The refund is the price less this. Empty in rows of the version before this one; the
-- next action on the order fills it in.
SET LOCAL lock_timeout = '10s';
ALTER TABLE commerce.returns ADD COLUMN adjusted_cents integer;

-- Down Migration
ALTER TABLE commerce.returns DROP COLUMN adjusted_cents;
