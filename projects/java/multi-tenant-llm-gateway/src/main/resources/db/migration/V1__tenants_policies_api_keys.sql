-- Tenants, their policies and API key hashes. The plaintext of a key is never stored.

CREATE TABLE tenants (
    tenant_id    text        PRIMARY KEY CHECK (tenant_id ~ '^[a-z0-9][a-z0-9_-]{0,62}$'),
    display_name text        NOT NULL,
    active       boolean     NOT NULL DEFAULT true,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE tenant_policies (
    tenant_id            text        PRIMARY KEY REFERENCES tenants (tenant_id) ON DELETE CASCADE,
    allowed_models       text[]      NOT NULL CHECK (cardinality(allowed_models) > 0),
    allowed_tools        text[]      NOT NULL DEFAULT '{}',
    requests_per_minute  integer     NOT NULL CHECK (requests_per_minute > 0),
    monthly_token_budget bigint      NOT NULL CHECK (monthly_token_budget > 0),
    updated_at           timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    key_id     text        PRIMARY KEY,
    tenant_id  text        NOT NULL REFERENCES tenants (tenant_id) ON DELETE CASCADE,
    key_hash   bytea       NOT NULL UNIQUE CHECK (octet_length(key_hash) = 32),  -- SHA-256
    label      text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);

CREATE INDEX api_keys_tenant_idx ON api_keys (tenant_id);
