-- Up Migration
--
-- One schema per service. A service reads and writes only its own schema; services talk to each
-- other through messages, so there are no foreign keys across schemas. `messaging` is shared
-- infrastructure: the transactional outbox, the consumers' processed-message ids, dead letters and
-- the database queue used when Kafka is not configured.

CREATE SCHEMA orders;
CREATE SCHEMA inventory;
CREATE SCHEMA payments;
CREATE SCHEMA shipping;
CREATE SCHEMA agent;
CREATE SCHEMA messaging;

-- ---------------------------------------------------------------- orders service (orders + saga)

CREATE TABLE orders.orders (
  id            text PRIMARY KEY,
  customer_id   text NOT NULL,
  status        text NOT NULL CHECK (status IN ('processing', 'on_hold', 'completed', 'cancelled')),
  total_cents   integer NOT NULL CHECK (total_cents >= 0),
  payment_token text NOT NULL,
  address       jsonb NOT NULL,
  note          text,
  trace_id      text,
  created_at    timestamptz NOT NULL,
  updated_at    timestamptz NOT NULL
);
CREATE INDEX orders_customer_created ON orders.orders (customer_id, created_at DESC);
CREATE INDEX orders_open_by_status ON orders.orders (status, updated_at) WHERE status IN ('processing', 'on_hold');

CREATE TABLE orders.order_items (
  order_id         text NOT NULL REFERENCES orders.orders (id) ON DELETE CASCADE,
  line_no          smallint NOT NULL CHECK (line_no > 0),
  sku              text NOT NULL,
  quantity         integer NOT NULL CHECK (quantity > 0),
  unit_price_cents integer NOT NULL CHECK (unit_price_cents >= 0),
  PRIMARY KEY (order_id, line_no)
);

CREATE TABLE orders.idempotency_keys (
  key          text PRIMARY KEY,
  request_hash char(64) NOT NULL,
  order_id     text NOT NULL REFERENCES orders.orders (id) ON DELETE CASCADE,
  created_at   timestamptz NOT NULL
);
CREATE INDEX idempotency_keys_created ON orders.idempotency_keys (created_at);

CREATE TABLE orders.saga_instances (
  order_id   text PRIMARY KEY REFERENCES orders.orders (id) ON DELETE CASCADE,
  state      text NOT NULL CHECK (state IN ('RESERVING_INVENTORY', 'AUTHORIZING_PAYMENT', 'CREATING_SHIPMENT',
                 'RESOLVING_ISSUE', 'AWAITING_HUMAN', 'AWAITING_CUSTOMER', 'COMPENSATING', 'COMPLETED', 'CANCELLED')),
  data       jsonb NOT NULL,
  updated_at timestamptz NOT NULL
);
-- Sagas that are still running, for operators and a future stuck-saga sweeper.
CREATE INDEX saga_instances_active ON orders.saga_instances (state, updated_at)
  WHERE state NOT IN ('COMPLETED', 'CANCELLED');

CREATE TABLE orders.saga_log (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  order_id   text NOT NULL REFERENCES orders.orders (id) ON DELETE CASCADE,
  at         timestamptz NOT NULL,
  direction  text NOT NULL CHECK (direction IN ('in', 'out', 'ignored')),
  type       text NOT NULL,
  message_id text NOT NULL,
  state      text NOT NULL,
  detail     jsonb NOT NULL
);
CREATE INDEX saga_log_order ON orders.saga_log (order_id, id);

-- ---------------------------------------------------------------- inventory service

CREATE TABLE inventory.stock (
  sku      text PRIMARY KEY,
  on_hand  integer NOT NULL CHECK (on_hand >= 0),
  reserved integer NOT NULL DEFAULT 0 CHECK (reserved >= 0),
  CONSTRAINT stock_not_oversold CHECK (reserved <= on_hand)
);

CREATE TABLE inventory.reservations (
  order_id text NOT NULL,
  sku      text NOT NULL REFERENCES inventory.stock (sku),
  quantity integer NOT NULL CHECK (quantity > 0),
  PRIMARY KEY (order_id, sku)
);

-- ---------------------------------------------------------------- payments service

CREATE TABLE payments.authorizations (
  id           text PRIMARY KEY,
  order_id     text NOT NULL,
  amount_cents integer NOT NULL CHECK (amount_cents >= 0),
  status       text NOT NULL CHECK (status IN ('authorized', 'voided')),
  created_at   timestamptz NOT NULL
);
CREATE INDEX authorizations_order ON payments.authorizations (order_id, created_at);

CREATE TABLE payments.attempts (
  order_id     text NOT NULL,
  attempt      smallint NOT NULL CHECK (attempt > 0),
  outcome      text NOT NULL CHECK (outcome IN ('authorized', 'declined')),
  decline_code text,
  PRIMARY KEY (order_id, attempt)
);

-- ---------------------------------------------------------------- shipping service

CREATE TABLE shipping.shipments (
  id              text PRIMARY KEY,
  order_id        text NOT NULL UNIQUE,
  tracking_number text NOT NULL,
  created_at      timestamptz NOT NULL
);

-- ---------------------------------------------------------------- issue agent

CREATE TABLE agent.model_calls (
  issue_id   text PRIMARY KEY,
  provider   text NOT NULL,
  raw_output text,
  error      text,
  latency_ms integer NOT NULL CHECK (latency_ms >= 0),
  created_at timestamptz NOT NULL,
  CHECK (raw_output IS NOT NULL OR error IS NOT NULL)
);

CREATE TABLE agent.decisions (
  issue_id   text PRIMARY KEY,
  order_id   text NOT NULL,
  decision   jsonb NOT NULL,
  created_at timestamptz NOT NULL
);
CREATE INDEX decisions_order ON agent.decisions (order_id);
-- Audit queries such as "every escalation for low confidence this week".
CREATE INDEX decisions_outcome ON agent.decisions ((decision ->> 'outcome'), created_at);

CREATE TABLE agent.reviews (
  id                text PRIMARY KEY,
  issue_id          text NOT NULL UNIQUE REFERENCES agent.decisions (issue_id),
  order_id          text NOT NULL,
  trigger           text NOT NULL,
  category          text,
  proposed_action   text,
  reasons           jsonb NOT NULL,
  context           jsonb NOT NULL,
  status            text NOT NULL CHECK (status IN ('open', 'resolved')),
  resolution_action text,
  reviewer          text,
  note              text,
  created_at        timestamptz NOT NULL,
  resolved_at       timestamptz,
  CHECK ((status = 'open') = (resolved_at IS NULL))
);
CREATE INDEX reviews_open ON agent.reviews (created_at, id) WHERE status = 'open';

-- ---------------------------------------------------------------- messaging infrastructure

CREATE TABLE messaging.outbox (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  message_id   uuid NOT NULL UNIQUE,
  topic        text NOT NULL,
  type         text NOT NULL,
  payload      jsonb NOT NULL,
  headers      jsonb NOT NULL,
  created_at   timestamptz NOT NULL,
  published_at timestamptz
);
-- The relay's query: unpublished rows in write order. Stays small because published rows leave it.
CREATE INDEX outbox_unpublished ON messaging.outbox (id) WHERE published_at IS NULL;

CREATE TABLE messaging.processed_messages (
  consumer     text NOT NULL,
  message_id   text NOT NULL,
  processed_at timestamptz NOT NULL,
  PRIMARY KEY (consumer, message_id)
);

CREATE TABLE messaging.dead_letters (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  message_id  text NOT NULL,
  topic       text NOT NULL,
  type        text NOT NULL,
  payload     jsonb NOT NULL,
  headers     jsonb NOT NULL,
  attempts    integer NOT NULL CHECK (attempts >= 0),
  last_error  text,
  dead_at     timestamptz NOT NULL,
  replayed_at timestamptz
);
CREATE INDEX dead_letters_not_replayed ON messaging.dead_letters (id) WHERE replayed_at IS NULL;

CREATE TABLE messaging.queue_messages (
  delivery_id  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  message_id   text NOT NULL,
  topic        text NOT NULL,
  type         text NOT NULL,
  payload      jsonb NOT NULL,
  headers      jsonb NOT NULL,
  attempts     integer NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL,
  created_at   timestamptz NOT NULL,
  last_error   text
);
CREATE INDEX queue_messages_topic_available ON messaging.queue_messages (topic, available_at, delivery_id);

-- Down Migration

DROP SCHEMA messaging CASCADE;
DROP SCHEMA agent CASCADE;
DROP SCHEMA shipping CASCADE;
DROP SCHEMA payments CASCADE;
DROP SCHEMA inventory CASCADE;
DROP SCHEMA orders CASCADE;
