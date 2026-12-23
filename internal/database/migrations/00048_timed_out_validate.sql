-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = 0; -- as 00010: the scan of a large runs table blocks no read or write

-- 00047's constraints, validated for the rows from before it; a validation holds a lock that lets
-- writes go on (SHARE UPDATE EXCLUSIVE).
ALTER TABLE runs VALIDATE CONSTRAINT runs_timed_out_red;
ALTER TABLE assignments VALIDATE CONSTRAINT assignments_timed_out_red;
