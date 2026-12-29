-- Up Migration
--
-- Who placed an order, who decided a review and who replayed a dead letter. The ids are the
-- accounts' ids in Keycloak, which stay the same when a name changes; the names are what a person
-- reads. Rows from before sign-in keep NULL. Adding a column without a default rewrites nothing.

ALTER TABLE orders.orders ADD COLUMN placed_by text, ADD COLUMN placed_by_name text;
ALTER TABLE orders.orders ADD CONSTRAINT orders_placed_by_named CHECK ((placed_by IS NULL) = (placed_by_name IS NULL));
-- A shop's own orders, newest first.
CREATE INDEX orders_placed_by ON orders.orders (placed_by, created_at DESC) WHERE placed_by IS NOT NULL;

ALTER TABLE agent.reviews ADD COLUMN reviewer_id text;
ALTER TABLE messaging.dead_letters ADD COLUMN replayed_by text;

-- Down Migration

ALTER TABLE messaging.dead_letters DROP COLUMN replayed_by;
ALTER TABLE agent.reviews DROP COLUMN reviewer_id;
ALTER TABLE orders.orders DROP CONSTRAINT orders_placed_by_named, DROP COLUMN placed_by, DROP COLUMN placed_by_name;
