-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A red verdict by the recipe's timeout (B132), beside the verdict. A constant default rewrites
-- nothing. Rows from before read false: their summary says "timed out after N s". Only a red run
-- times out; NOT VALID, 00048 validates.
ALTER TABLE runs ADD COLUMN timed_out boolean NOT NULL DEFAULT false;
ALTER TABLE assignments ADD COLUMN timed_out boolean NOT NULL DEFAULT false;
ALTER TABLE runs ADD CONSTRAINT runs_timed_out_red CHECK (NOT timed_out OR verdict IS NOT DISTINCT FROM 'red') NOT VALID;
ALTER TABLE assignments ADD CONSTRAINT assignments_timed_out_red CHECK (NOT timed_out OR verdict IS NOT DISTINCT FROM 'red') NOT VALID;
