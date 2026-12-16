-- Up Migration
-- Registered MCP clients. API keys are never stored: key_sha256 is the SHA-256 hex digest of the key,
-- and it is unique, so authentication is one index lookup by digest.
CREATE TABLE clients (
  id                  text PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9-]{1,62}$'),
  description         text NOT NULL DEFAULT '' CHECK (length(description) <= 200),
  key_sha256          char(64) NOT NULL UNIQUE CHECK (key_sha256 ~ '^[0-9a-f]{64}$'),
  scopes              text[] NOT NULL CHECK (
                        cardinality(scopes) >= 1
                        AND scopes <@ ARRAY['runbooks:read', 'status:read', 'metrics:read', 'incidents:read', 'incidents:write']
                      ),
  allowed_tools       text[],
  rate_capacity       double precision CHECK (rate_capacity > 0 AND rate_capacity <= 10000),
  rate_refill_per_sec double precision CHECK (rate_refill_per_sec > 0 AND rate_refill_per_sec <= 10000),
  tool_rate_limits    jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(tool_rate_limits) = 'object'),
  revoked             boolean NOT NULL DEFAULT false,
  revoked_at          timestamptz,
  created_at          timestamptz NOT NULL DEFAULT now(),
  updated_at          timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT clients_rate_limit_pair CHECK ((rate_capacity IS NULL) = (rate_refill_per_sec IS NULL)),
  CONSTRAINT clients_revoked_at CHECK (revoked = (revoked_at IS NOT NULL))
);

-- Down Migration
DROP TABLE clients;
