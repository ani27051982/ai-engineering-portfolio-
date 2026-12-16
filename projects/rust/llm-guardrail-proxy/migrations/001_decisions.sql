-- One row per guardrail decision, written by the analytics consumer (or directly by
-- the proxy when Kafka is not configured). Prompts are never stored: only their hash.
CREATE TABLE decisions (
    id               UUID PRIMARY KEY,
    ts               TIMESTAMPTZ NOT NULL,
    tenant           TEXT NOT NULL,
    key_id           TEXT NOT NULL,
    route            TEXT NOT NULL CHECK (route IN ('chat_completions', 'messages')),
    model            TEXT,
    policy_id        TEXT NOT NULL,
    policy_version   TEXT NOT NULL,
    outcome          TEXT NOT NULL CHECK (outcome IN ('allowed', 'redacted', 'blocked', 'error')),
    reason           TEXT,
    input_findings   JSONB NOT NULL DEFAULT '{}'::jsonb,
    output_findings  JSONB NOT NULL DEFAULT '{}'::jsonb,
    injection_score  DOUBLE PRECISION,
    topics           TEXT[] NOT NULL DEFAULT '{}',
    input_tokens     BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens    BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    tokens_estimated BOOLEAN NOT NULL DEFAULT false,
    cost_usd         DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (cost_usd >= 0),
    upstream         TEXT,
    upstream_kind    TEXT,
    fallback         BOOLEAN NOT NULL DEFAULT false,
    attempts         INTEGER NOT NULL DEFAULT 0,
    latency_ms       BIGINT NOT NULL DEFAULT 0,
    upstream_ms      BIGINT,
    stream           BOOLEAN NOT NULL DEFAULT false,
    status           INTEGER NOT NULL,
    prompt_sha256    TEXT NOT NULL,
    instance         TEXT NOT NULL,
    recorded_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX decisions_ts_idx ON decisions (ts DESC);
CREATE INDEX decisions_tenant_ts_idx ON decisions (tenant, ts DESC);
CREATE INDEX decisions_policy_ts_idx ON decisions (policy_id, ts DESC);
CREATE INDEX decisions_outcome_ts_idx ON decisions (outcome, ts DESC);
