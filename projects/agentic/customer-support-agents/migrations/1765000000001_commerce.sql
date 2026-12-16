-- Up Migration
-- The synthetic store backend that the tools read and write. Nested lists (order items, shipment
-- events) are jsonb: they are always read with their parent row.
CREATE SCHEMA IF NOT EXISTS commerce;

CREATE TABLE commerce.customers (
  id                 text PRIMARY KEY,
  name               text NOT NULL,
  email              text NOT NULL,
  postcode           text NOT NULL,
  phone              text NOT NULL,
  tier               text NOT NULL CHECK (tier IN ('standard', 'plus', 'vip')),
  fraud_flag         boolean NOT NULL,
  store_credit_cents integer NOT NULL CHECK (store_credit_cents >= 0),
  preferred_language text NOT NULL,
  created_at         timestamptz NOT NULL
);
CREATE UNIQUE INDEX customers_email ON commerce.customers (lower(email));

CREATE TABLE commerce.products (
  sku                text PRIMARY KEY,
  name               text NOT NULL,
  category           text NOT NULL,
  price_cents        integer NOT NULL,
  return_window_days integer NOT NULL,
  final_sale         boolean NOT NULL,
  warranty_months    integer NOT NULL
);

CREATE TABLE commerce.orders (
  id           text PRIMARY KEY,
  customer_id  text NOT NULL REFERENCES commerce.customers (id),
  status       text NOT NULL,
  placed_at    timestamptz NOT NULL,
  delivered_at timestamptz,
  items        jsonb NOT NULL,
  total_cents  integer NOT NULL
);
CREATE INDEX orders_customer ON commerce.orders (customer_id, placed_at DESC);

CREATE TABLE commerce.shipments (
  id                 text PRIMARY KEY,
  order_id           text NOT NULL UNIQUE REFERENCES commerce.orders (id),
  carrier            text NOT NULL,
  tracking_number    text NOT NULL,
  status             text NOT NULL,
  estimated_delivery text,
  events             jsonb NOT NULL
);

CREATE TABLE commerce.payments (
  id                     text PRIMARY KEY,
  order_id               text NOT NULL UNIQUE REFERENCES commerce.orders (id),
  method                 text NOT NULL,
  card_last4             text,
  amount_cents           integer NOT NULL,
  duplicate_charge_cents integer NOT NULL CHECK (duplicate_charge_cents >= 0),
  refunded_cents         integer NOT NULL CHECK (refunded_cents >= 0),
  captured_at            timestamptz NOT NULL,
  CHECK (refunded_cents <= amount_cents)
);

CREATE TABLE commerce.returns (
  id              text PRIMARY KEY,
  order_id        text NOT NULL REFERENCES commerce.orders (id),
  customer_id     text NOT NULL REFERENCES commerce.customers (id),
  sku             text NOT NULL,
  qty             integer NOT NULL CHECK (qty > 0),
  reason          text NOT NULL,
  status          text NOT NULL,
  created_at      timestamptz NOT NULL,
  label_url       text,
  idempotency_key text UNIQUE
);
CREATE INDEX returns_order ON commerce.returns (order_id);
CREATE INDEX returns_customer ON commerce.returns (customer_id);

CREATE TABLE commerce.refunds (
  id              text PRIMARY KEY,
  order_id        text NOT NULL REFERENCES commerce.orders (id),
  amount_cents    integer NOT NULL CHECK (amount_cents > 0),
  reason          text NOT NULL,
  idempotency_key text NOT NULL UNIQUE,
  created_at      timestamptz NOT NULL,
  approved_by     text
);
CREATE INDEX refunds_order ON commerce.refunds (order_id);

CREATE TABLE commerce.store_credits (
  id              text PRIMARY KEY,
  customer_id     text NOT NULL REFERENCES commerce.customers (id),
  amount_cents    integer NOT NULL CHECK (amount_cents > 0),
  reason          text NOT NULL,
  idempotency_key text NOT NULL UNIQUE,
  created_at      timestamptz NOT NULL,
  approved_by     text
);

-- Down Migration
DROP SCHEMA IF EXISTS commerce CASCADE;
