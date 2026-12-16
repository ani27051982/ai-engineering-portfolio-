-- Daily totals per tenant, policy and outcome (UTC days). Updated in the same
-- transaction as the decision insert, and only when the insert added a row, so a
-- redelivered Kafka record is not counted twice.
CREATE TABLE decision_daily (
    day            DATE NOT NULL,
    tenant         TEXT NOT NULL,
    policy_id      TEXT NOT NULL,
    outcome        TEXT NOT NULL,
    requests       BIGINT NOT NULL DEFAULT 0,
    input_tokens   BIGINT NOT NULL DEFAULT 0,
    output_tokens  BIGINT NOT NULL DEFAULT 0,
    cost_usd       DOUBLE PRECISION NOT NULL DEFAULT 0,
    latency_ms_sum BIGINT NOT NULL DEFAULT 0,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (day, tenant, policy_id, outcome)
);

CREATE INDEX decision_daily_tenant_idx ON decision_daily (tenant, day DESC);
