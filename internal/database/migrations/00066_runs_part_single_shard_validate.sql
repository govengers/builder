-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- The rows 00065 did not look at: all of them held to 2 shards or more, so none fails.
ALTER TABLE runs VALIDATE CONSTRAINT runs_part;
