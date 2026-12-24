-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- With standbys (design B160, B162) the row names the process that leads, when it last committed
-- that it does, and the last forced takeover.
ALTER TABLE leadership
    ADD COLUMN process      text,
    ADD COLUMN confirmed_at timestamptz,
    ADD COLUMN forced_at    timestamptz,
    ADD COLUMN forced_by    text,
    -- the largest grace a leader told the agents' fences from, 0 none (B85): kept with or without
    -- standbys, so that a leader without them honours what one with them promised.
    ADD COLUMN promised_grace_seconds bigint NOT NULL DEFAULT 0;

-- One row per server process of an installation with standbys, written by that process alone.
CREATE TABLE server_processes (
    process text PRIMARY KEY,
    node    text NOT NULL DEFAULT '',
    -- host:port where the other servers reach this one, empty when it is not known.
    address text NOT NULL DEFAULT '',
    release text NOT NULL,
    schema_version bigint NOT NULL,
    state   text NOT NULL,
    healthy boolean NOT NULL DEFAULT true,
    seen_at timestamptz NOT NULL
);
