-- +goose Up
-- Validates the check of 00015 (DAT-006): VALIDATE CONSTRAINT scans the runs under a SHARE UPDATE
-- EXCLUSIVE lock, which blocks no read and no write of a run, so the scan has no statement
-- timeout. Every row held the check 00015 replaced, which implies this one, so none fails.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = 0;

ALTER TABLE runs VALIDATE CONSTRAINT runs_commit;
