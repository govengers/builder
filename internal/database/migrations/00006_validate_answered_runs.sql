-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- The constraints 00004 added NOT VALID, validated now: VALIDATE CONSTRAINT scans runs under a
-- lock that lets reads and writes go on (DAT-006).
ALTER TABLE runs VALIDATE CONSTRAINT runs_saved_seconds;
ALTER TABLE runs VALIDATE CONSTRAINT runs_workspace_commit;
ALTER TABLE runs VALIDATE CONSTRAINT runs_execution_policy;
ALTER TABLE runs VALIDATE CONSTRAINT runs_answered_from_fkey;
ALTER TABLE runs VALIDATE CONSTRAINT runs_answered_green;
