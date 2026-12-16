-- Up Migration
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE conversations (
  id           text PRIMARY KEY,
  status       text NOT NULL CHECK (status IN ('open', 'awaiting_customer', 'awaiting_approval', 'handed_off', 'resolved')),
  channel      text NOT NULL,
  customer_name text,
  customer_id  text,
  state        jsonb NOT NULL,
  created_at   timestamptz NOT NULL,
  updated_at   timestamptz NOT NULL
);
CREATE INDEX conversations_status_updated ON conversations (status, updated_at DESC);
CREATE INDEX conversations_updated ON conversations (updated_at DESC);

CREATE TABLE messages (
  id                text PRIMARY KEY,
  conversation_id   text NOT NULL REFERENCES conversations (id) ON DELETE CASCADE,
  turn              integer NOT NULL,
  role              text NOT NULL CHECK (role IN ('customer', 'agent', 'human', 'system')),
  agent             text,
  text              text NOT NULL,
  client_message_id text,
  created_at        timestamptz NOT NULL,
  seq               bigserial NOT NULL
);
CREATE INDEX messages_conversation ON messages (conversation_id, seq);
CREATE UNIQUE INDEX messages_client_id ON messages (conversation_id, client_message_id) WHERE client_message_id IS NOT NULL;

-- One row per orchestrator step; the latest row of a conversation is where a crashed turn resumes.
CREATE TABLE checkpoints (
  conversation_id text NOT NULL REFERENCES conversations (id) ON DELETE CASCADE,
  seq             integer NOT NULL,
  turn            integer NOT NULL,
  node            text NOT NULL,
  turn_state      jsonb NOT NULL,
  state           jsonb NOT NULL,
  created_at      timestamptz NOT NULL,
  PRIMARY KEY (conversation_id, seq)
);

CREATE TABLE trace_events (
  conversation_id text NOT NULL REFERENCES conversations (id) ON DELETE CASCADE,
  seq             integer NOT NULL,
  turn            integer NOT NULL,
  type            text NOT NULL,
  agent           text,
  data            jsonb NOT NULL,
  at              timestamptz NOT NULL,
  PRIMARY KEY (conversation_id, seq)
);

CREATE TABLE actions (
  id              text PRIMARY KEY,
  conversation_id text NOT NULL REFERENCES conversations (id) ON DELETE CASCADE,
  turn            integer NOT NULL,
  agent           text NOT NULL,
  tool            text NOT NULL,
  args            jsonb NOT NULL,
  idempotency_key text NOT NULL UNIQUE,
  status          text NOT NULL CHECK (status IN ('executed', 'pending_approval', 'denied', 'rejected')),
  amount_cents    integer,
  rules           text[] NOT NULL,
  reasons         text[] NOT NULL,
  result          jsonb,
  approval_id     text,
  created_at      timestamptz NOT NULL,
  executed_at     timestamptz
);
CREATE INDEX actions_conversation ON actions (conversation_id, created_at);

CREATE TABLE approvals (
  id              text PRIMARY KEY,
  conversation_id text NOT NULL REFERENCES conversations (id) ON DELETE CASCADE,
  action_id       text NOT NULL REFERENCES actions (id),
  tool            text NOT NULL,
  args            jsonb NOT NULL,
  amount_cents    integer NOT NULL,
  reasons         text[] NOT NULL,
  requested_by    text NOT NULL,
  status          text NOT NULL CHECK (status IN ('pending', 'approved', 'rejected')),
  created_at      timestamptz NOT NULL,
  decided_at      timestamptz,
  reviewer        text,
  note            text
);
-- At most one pending approval per conversation.
CREATE UNIQUE INDEX approvals_one_pending ON approvals (conversation_id) WHERE status = 'pending';
CREATE INDEX approvals_status ON approvals (status, created_at DESC);

-- Append-only, hash-chained. audit_head is a one-row table locked while an entry is appended,
-- so concurrent writers serialise and the chain has no forks or gaps.
CREATE TABLE audit_log (
  seq             bigint PRIMARY KEY,
  ts              timestamptz NOT NULL,
  conversation_id text,
  actor           text NOT NULL,
  event           text NOT NULL,
  data            jsonb NOT NULL,
  prev_hash       text NOT NULL,
  hash            text NOT NULL
);
CREATE INDEX audit_conversation ON audit_log (conversation_id, seq);
CREATE TABLE audit_head (
  id        boolean PRIMARY KEY DEFAULT true CHECK (id),
  seq       bigint NOT NULL,
  hash      text NOT NULL
);
INSERT INTO audit_head (id, seq, hash) VALUES (true, 0, repeat('0', 64));

CREATE FUNCTION audit_log_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'audit_log is append-only';
END;
$$;
CREATE TRIGGER audit_log_no_update BEFORE UPDATE OR DELETE ON audit_log
  FOR EACH ROW EXECUTE FUNCTION audit_log_append_only();

CREATE TABLE eval_runs (
  id         text PRIMARY KEY,
  created_at timestamptz NOT NULL,
  report     jsonb NOT NULL
);

-- Long-term customer memory: short notes recalled by vector similarity.
CREATE TABLE customer_memory (
  id          bigserial PRIMARY KEY,
  customer_id text NOT NULL,
  kind        text NOT NULL CHECK (kind IN ('preference', 'prior_issue')),
  text        text NOT NULL,
  embedding   vector(384) NOT NULL,
  created_at  timestamptz NOT NULL
);
CREATE INDEX customer_memory_customer ON customer_memory (customer_id, created_at DESC);

-- Down Migration
DROP TABLE IF EXISTS customer_memory;
DROP TABLE IF EXISTS eval_runs;
DROP TRIGGER IF EXISTS audit_log_no_update ON audit_log;
DROP FUNCTION IF EXISTS audit_log_append_only();
DROP TABLE IF EXISTS audit_head;
DROP TABLE IF EXISTS audit_log;
DROP TABLE IF EXISTS approvals;
DROP TABLE IF EXISTS actions;
DROP TABLE IF EXISTS trace_events;
DROP TABLE IF EXISTS checkpoints;
DROP TABLE IF EXISTS messages;
DROP TABLE IF EXISTS conversations;
