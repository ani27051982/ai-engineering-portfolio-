-- Incidents, the alerts attached to them, agent runs with their checkpoints and step trace,
-- tool calls, approvals and the idempotency record of executed actions.

CREATE TABLE incidents (
  id            text PRIMARY KEY,
  fingerprint   text NOT NULL,
  scenario      text NOT NULL,
  service       text NOT NULL,
  signal        text NOT NULL,
  title         text NOT NULL,
  status        text NOT NULL CHECK (status IN ('running', 'awaiting_approval', 'mitigated',
                  'resolved', 'escalated', 'duplicate', 'failed')),
  severity      text CHECK (severity IN ('SEV1', 'SEV2', 'SEV3', 'SEV4')),
  duplicate_of  text REFERENCES incidents (id),
  hypothesis    jsonb,
  alert         jsonb NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now(),
  closed_at     timestamptz
);
CREATE INDEX incidents_open_idx ON incidents (scenario, service)
  WHERE status IN ('running', 'awaiting_approval');
CREATE INDEX incidents_created_idx ON incidents (created_at DESC);

-- Every alert that reached the responder, so a redelivered Kafka record is recognised.
CREATE TABLE incident_alerts (
  alert_id     text PRIMARY KEY,
  incident_id  text NOT NULL REFERENCES incidents (id),
  alert        jsonb NOT NULL,
  received_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX incident_alerts_incident_idx ON incident_alerts (incident_id);

CREATE TABLE runs (
  id           text PRIMARY KEY,
  incident_id  text NOT NULL REFERENCES incidents (id),
  status       text NOT NULL,
  model        text NOT NULL,
  fence        bigint NOT NULL DEFAULT 0,  -- highest fencing token that has written to this run
  last_seq     integer NOT NULL DEFAULT 0,
  next_node    text,
  started_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now(),
  finished_at  timestamptz
);
CREATE INDEX runs_incident_idx ON runs (incident_id);
CREATE INDEX runs_active_idx ON runs (updated_at) WHERE status = 'running';

-- The full state after every node; the latest one is where a resumed run continues.
CREATE TABLE checkpoints (
  run_id      text NOT NULL REFERENCES runs (id),
  seq         integer NOT NULL CHECK (seq > 0),
  node        text NOT NULL,
  next_node   text,
  state       jsonb NOT NULL,
  fence       bigint,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, seq)
);

-- The trace: one row per node execution (written in the same transaction as its checkpoint).
CREATE TABLE steps (
  run_id       text NOT NULL REFERENCES runs (id),
  seq          integer NOT NULL,
  node         text NOT NULL,
  status       text NOT NULL,
  next_node    text,
  interrupted  text,
  duration_ms  double precision NOT NULL,
  detail       jsonb NOT NULL DEFAULT '{}',
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, seq)
);

CREATE TABLE tool_calls (
  id           bigserial PRIMARY KEY,
  run_id       text NOT NULL REFERENCES runs (id),
  incident_id  text NOT NULL,
  agent        text NOT NULL,
  tool         text NOT NULL,
  args         jsonb NOT NULL,
  outcome      text NOT NULL CHECK (outcome IN ('ok', 'denied', 'invalid', 'error')),
  reason       text,
  evidence_id  text,
  latency_ms   double precision NOT NULL,
  sim_minute   integer NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX tool_calls_run_idx ON tool_calls (run_id, id);

CREATE TABLE approvals (
  id            text PRIMARY KEY,
  incident_id   text NOT NULL REFERENCES incidents (id),
  run_id        text NOT NULL REFERENCES runs (id),
  action        jsonb NOT NULL,
  risk          text NOT NULL,
  reasons       jsonb NOT NULL DEFAULT '[]',
  status        text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected')),
  approver      text,
  reason        text,
  requested_at  timestamptz NOT NULL DEFAULT now(),
  decided_at    timestamptz
);
-- at most one pending approval per incident
CREATE UNIQUE INDEX approvals_one_pending_idx ON approvals (incident_id) WHERE status = 'pending';

-- Idempotency of side effects: an action is executed once per key (run, proposal number),
-- so a run resumed after a crash between "executed" and "checkpointed" does not repeat it.
CREATE TABLE actions (
  idempotency_key  text PRIMARY KEY,
  incident_id      text NOT NULL REFERENCES incidents (id),
  run_id           text NOT NULL REFERENCES runs (id),
  action           jsonb NOT NULL,
  outcome          text NOT NULL,
  message          text NOT NULL,
  sim_minute       integer NOT NULL,
  executed_at      timestamptz NOT NULL DEFAULT now()
);
