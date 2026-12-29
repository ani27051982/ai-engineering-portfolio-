-- Up Migration
-- How a price adjustment is split over the order's items ({"sku": cents}), so a later return of an
-- item is not refunded at a price that was already partly paid back.
SET LOCAL lock_timeout = '10s';
ALTER TABLE commerce.refunds ADD COLUMN items jsonb;

-- Down Migration
ALTER TABLE commerce.refunds DROP COLUMN items;
