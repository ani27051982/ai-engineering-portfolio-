-- Written by the usage pipeline: directly (postgres profile only) or by the gateway-billing
-- Kafka consumer. request_id is the idempotency key: a redelivered event inserts nothing.

-- Every API request, including rejected and unauthenticated ones (no foreign key on tenant_id).
CREATE TABLE audit_records (
    request_id        text        PRIMARY KEY,
    occurred_at       timestamptz NOT NULL,
    tenant_id         text        NOT NULL,
    method            text        NOT NULL,
    path              text        NOT NULL,
    status            smallint    NOT NULL CHECK (status BETWEEN 100 AND 599),
    latency_ms        bigint      NOT NULL CHECK (latency_ms >= 0),
    model             text,
    provider          text,
    provider_model    text,
    cache_hit         boolean     NOT NULL,
    total_tokens      bigint      NOT NULL CHECK (total_tokens >= 0),
    recorded_at       timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX audit_records_time_idx ON audit_records (occurred_at DESC);
CREATE INDEX audit_records_tenant_time_idx ON audit_records (tenant_id, occurred_at DESC);

-- One row per served (billable) chat request: tokens and cost.
CREATE TABLE usage_ledger (
    request_id        text           PRIMARY KEY REFERENCES audit_records (request_id),
    tenant_id         text           NOT NULL REFERENCES tenants (tenant_id),
    occurred_at       timestamptz    NOT NULL,
    model             text           NOT NULL,
    provider          text,
    provider_model    text,
    cache_hit         boolean        NOT NULL,
    prompt_tokens     bigint         NOT NULL CHECK (prompt_tokens >= 0),
    completion_tokens bigint         NOT NULL CHECK (completion_tokens >= 0),
    cost_usd          numeric(18, 8) NOT NULL CHECK (cost_usd >= 0)
);

CREATE INDEX usage_ledger_tenant_time_idx ON usage_ledger (tenant_id, occurred_at DESC);

-- Per tenant, per UTC day totals maintained incrementally from the ledger inserts.
CREATE TABLE usage_daily (
    tenant_id         text           NOT NULL REFERENCES tenants (tenant_id),
    usage_date        date           NOT NULL,
    requests          bigint         NOT NULL DEFAULT 0,
    cache_hits        bigint         NOT NULL DEFAULT 0,
    prompt_tokens     bigint         NOT NULL DEFAULT 0,
    completion_tokens bigint         NOT NULL DEFAULT 0,
    cost_usd          numeric(18, 8) NOT NULL DEFAULT 0,
    updated_at        timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, usage_date)
);
