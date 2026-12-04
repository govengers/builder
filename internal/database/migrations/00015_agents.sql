-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The role agent (design B82): a key that runs runs over the agent socket and may do nothing
-- else. The check is replaced NOT VALID; 00016 validates it.
ALTER TABLE api_keys DROP CONSTRAINT api_keys_role_check;
ALTER TABLE api_keys ADD CONSTRAINT api_keys_role_check CHECK (role IN ('admin', 'member', 'agent')) NOT VALID;

-- agents are the agents that ever connected, one row per agent key (B82): its process's session
-- and version, the limits and slots of its hello, the generation of its current connection and
-- when that connected and disconnected. Written on connect and disconnect only.
CREATE TABLE agents (
    key_id          uuid PRIMARY KEY REFERENCES api_keys (id),
    session         uuid NOT NULL,
    version         text NOT NULL CHECK (version <> '' AND octet_length(version) <= 100),
    cpus            double precision NOT NULL CHECK (cpus > 0),
    memory_bytes    bigint NOT NULL CHECK (memory_bytes > 0),
    processes       bigint NOT NULL CHECK (processes > 0),
    capacity        bigint NOT NULL CHECK (capacity >= 0),
    generation      bigint NOT NULL CHECK (generation > 0),
    connected_at    timestamptz NOT NULL,
    disconnected_at timestamptz,
    CHECK (disconnected_at IS NULL OR disconnected_at >= connected_at)
);

