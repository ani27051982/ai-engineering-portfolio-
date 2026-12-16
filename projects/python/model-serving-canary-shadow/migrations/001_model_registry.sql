-- Model registry: versions, the production pointer with its rollback stack, and an
-- append-only audit of every registration, promotion and rollback.

CREATE TABLE registered_models (
    model_name          text PRIMARY KEY CHECK (length(model_name) BETWEEN 1 AND 200),
    production_version  integer,
    -- Earlier production versions, oldest first. Rollback pops the last element.
    production_history  integer[] NOT NULL DEFAULT '{}',
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE model_versions (
    model_name       text NOT NULL REFERENCES registered_models (model_name) ON DELETE CASCADE,
    version_number   integer NOT NULL CHECK (version_number > 0),
    created_at       timestamptz NOT NULL DEFAULT now(),
    description      text NOT NULL DEFAULT '',
    metrics          jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(metrics) = 'object'),
    params           jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(params) = 'object'),
    -- The joblib artifact is stored either in the row or as a path on shared storage.
    artifact         bytea,
    artifact_uri     text,
    artifact_sha256  char(64) NOT NULL,
    artifact_bytes   bigint NOT NULL CHECK (artifact_bytes > 0),
    PRIMARY KEY (model_name, version_number),
    CONSTRAINT artifact_in_row_or_uri CHECK ((artifact IS NULL) <> (artifact_uri IS NULL))
);

-- The production pointer must name a registered version. MATCH SIMPLE (the default)
-- skips the check while production_version is NULL.
ALTER TABLE registered_models
    ADD CONSTRAINT production_version_exists
    FOREIGN KEY (model_name, production_version)
    REFERENCES model_versions (model_name, version_number);

CREATE TABLE model_release_audit (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    model_name    text NOT NULL REFERENCES registered_models (model_name) ON DELETE CASCADE,
    action        text NOT NULL CHECK (action IN ('register', 'promote', 'rollback')),
    from_version  integer,
    to_version    integer,
    actor         text,
    details       jsonb NOT NULL DEFAULT '{}'::jsonb,
    occurred_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX model_release_audit_model_time
    ON model_release_audit (model_name, occurred_at DESC, id DESC);
