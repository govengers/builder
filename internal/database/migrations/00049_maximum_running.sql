-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The most runs of a project that execute at once (B139), null for no limit. The CHECK is NOT
-- VALID, which skips the scan: every row is null when the column is new.
ALTER TABLE projects ADD COLUMN maximum_running integer;
ALTER TABLE projects ADD CONSTRAINT projects_maximum_running CHECK (maximum_running BETWEEN 1 AND 1000) NOT VALID;
