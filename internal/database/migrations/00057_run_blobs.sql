-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- run_blobs names the files a run's agent gave the server (design B144): each a name of the run's
-- and the sha256 of the bytes, which are kept once per project under <data>/blobs/<project id>/.
-- A blob stays as long as a row names it. transient rows are a unit run's build's binaries, which
-- nobody needs once the run ended.
CREATE TABLE run_blobs (
    run_id     uuid    NOT NULL REFERENCES runs (id),
    name       text    NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 1024),
    sha256     text    NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    bytes      bigint  NOT NULL CHECK (bytes >= 0),
    executable boolean NOT NULL,
    transient  boolean NOT NULL,
    PRIMARY KEY (run_id, name)
);
CREATE INDEX run_blobs_sha256 ON run_blobs (sha256);
