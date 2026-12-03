-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- api_keys are the credentials of every API route, kept by their SHA-256 (internal/secret). A
-- revoked key stays, so the runs and projects that name it still lead to it.
CREATE TABLE api_keys (
    id         uuid PRIMARY KEY DEFAULT uuidv7(),
    name       text NOT NULL CHECK (name <> '' AND char_length(name) <= 100),
    role       text NOT NULL CHECK (role IN ('admin', 'member')),
    key_hash   bytea NOT NULL UNIQUE CHECK (octet_length(key_hash) = 32),
    created_by uuid REFERENCES api_keys (id), -- NULL for the bootstrap key
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_by uuid REFERENCES api_keys (id),
    revoked_at timestamptz,
    CHECK ((revoked_at IS NULL) = (revoked_by IS NULL))
);
CREATE INDEX api_keys_active_role ON api_keys (role) WHERE revoked_at IS NULL;

-- projects are the repositories builder runs recipes for; the name is a slug of the git URL and
-- the API and never changes, storage uses the id (design B60).
CREATE TABLE projects (
    id         uuid PRIMARY KEY DEFAULT uuidv7(),
    name       text NOT NULL UNIQUE CHECK (name ~ '^[a-z0-9][a-z0-9-]{0,62}$'),
    image      text NOT NULL CHECK (image <> '' AND octet_length(image) <= 255),
    origin_url text CHECK (origin_url <> '' AND octet_length(origin_url) <= 2048),
    created_by uuid NOT NULL REFERENCES api_keys (id),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_by uuid NOT NULL REFERENCES api_keys (id),
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- builder_valid_arguments says whether an argument list is one-dimensional, starts at index 1 (so
-- command[1] is its executable) and holds no NULL and no argument over 4096 bytes, as
-- model.Recipe does (DAT-007).
CREATE FUNCTION builder_valid_arguments(arguments text[]) RETURNS boolean
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    RETURN array_ndims(arguments) = 1 AND array_lower(arguments, 1) = 1 AND NOT EXISTS (
        SELECT FROM unnest(arguments) AS argument WHERE argument IS NULL OR octet_length(argument) > 4096
    );

-- recipes are a project's commands (design B13), in the order the project lists them.
CREATE TABLE recipes (
    project_id      uuid NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    name            text NOT NULL CHECK (name ~ '^[a-z0-9][a-z0-9-]{0,62}$'),
    -- a position among at most 50 recipes
    -- squawk-ignore prefer-bigint-over-int
    position        integer NOT NULL CHECK (position BETWEEN 0 AND 49),
    command         text[] NOT NULL CHECK (cardinality(command) BETWEEN 1 AND 100 AND builder_valid_arguments(command) AND command[1] <> ''),
    -- seconds of at most a day
    -- squawk-ignore prefer-bigint-over-int
    timeout_seconds integer NOT NULL CHECK (timeout_seconds BETWEEN 1 AND 86400),
    kind            text NOT NULL CHECK (kind IN ('check', 'full')),
    PRIMARY KEY (project_id, name),
    UNIQUE (project_id, position)
);

-- runs are the requests to judge a tree. A run copies its recipe and the project's image when it is
-- requested (design B61), so a later change of the project leaves it as it was; the executor
-- records the image's digest. Every state change has its time; created_at is the request's.
CREATE TABLE runs (
    id              uuid PRIMARY KEY DEFAULT uuidv7(),
    project_id      uuid NOT NULL REFERENCES projects (id),
    recipe          text NOT NULL CHECK (recipe <> ''),
    command         text[] NOT NULL CHECK (cardinality(command) BETWEEN 1 AND 100 AND builder_valid_arguments(command) AND command[1] <> ''),
    -- seconds of at most a day
    -- squawk-ignore prefer-bigint-over-int
    timeout_seconds integer NOT NULL CHECK (timeout_seconds BETWEEN 1 AND 86400),
    kind            text NOT NULL CHECK (kind IN ('check', 'full')),
    image           text NOT NULL CHECK (image <> '' AND octet_length(image) <= 255),
    image_digest    text CHECK (image_digest ~ '^[a-z0-9]+:[0-9a-f]{32,128}$'),
    state           text NOT NULL CHECK (state IN ('waiting', 'queued', 'running', 'finished', 'cancelled')),
    verdict         text CHECK (verdict IN ('green', 'red', 'errored')),
    commit_hash     text CHECK (commit_hash ~ '^[0-9a-f]{40}([0-9a-f]{24})?$'),
    tree_hash       text CHECK (tree_hash ~ '^[0-9a-f]{40}([0-9a-f]{24})?$'),
    -- a process exit code
    -- squawk-ignore prefer-bigint-over-int
    exit_code       integer,
    summary         text NOT NULL DEFAULT '' CHECK (octet_length(summary) <= 500),
    push_token_hash bytea UNIQUE CHECK (octet_length(push_token_hash) = 32),
    requested_by    uuid NOT NULL REFERENCES api_keys (id),
    cancelled_by    uuid REFERENCES api_keys (id),
    created_at      timestamptz NOT NULL DEFAULT now(),
    queued_at       timestamptz,
    started_at      timestamptz,
    finished_at     timestamptz,
    cancelled_at    timestamptz,
    CHECK ((state = 'finished') = (verdict IS NOT NULL)),
    CHECK ((state = 'finished') = (finished_at IS NOT NULL)),
    CHECK ((state = 'cancelled') = (cancelled_at IS NOT NULL)),
    CHECK (cancelled_by IS NULL OR cancelled_at IS NOT NULL), -- a cancel of the server's own names nobody
    CHECK (state IN ('waiting', 'cancelled') OR commit_hash IS NOT NULL)
);
CREATE INDEX runs_created_at ON runs (created_at DESC, id DESC);
CREATE INDEX runs_project_id_created_at ON runs (project_id, created_at DESC, id DESC);
CREATE INDEX runs_open_state ON runs (state, created_at) WHERE state IN ('waiting', 'queued', 'running');
CREATE INDEX runs_requested_by ON runs (requested_by);
CREATE INDEX runs_cancelled_by ON runs (cancelled_by);
CREATE INDEX projects_created_by ON projects (created_by);
CREATE INDEX projects_updated_by ON projects (updated_by);
CREATE INDEX api_keys_created_by ON api_keys (created_by);
CREATE INDEX api_keys_revoked_by ON api_keys (revoked_by);
