-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- Where the caller of a run works (B127, B142): a hash the client makes, null for a run that
-- replaces none. A nullable column without a default rewrites nothing, and the check is validated
-- in 00060, apart, so no scan blocks a write.
ALTER TABLE runs ADD COLUMN line text;
ALTER TABLE runs ADD CONSTRAINT runs_line CHECK (line ~ '^[0-9a-f]{64}$') NOT VALID;
