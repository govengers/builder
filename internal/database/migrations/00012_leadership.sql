-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- leadership binds the database to one installation and counts its leaders (design B81): at most
-- one row, written by the first server with the installation id of its data directory; every
-- acquisition of the leader's lock raises the epoch.
CREATE TABLE leadership (
    singleton       boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    installation_id uuid NOT NULL,
    epoch           bigint NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    acquired_at     timestamptz NOT NULL DEFAULT now()
);
