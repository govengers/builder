-- +goose Up
-- Validates the checks of 00007 (DAT-006): VALIDATE CONSTRAINT scans the runs under a SHARE UPDATE
-- EXCLUSIVE lock, which blocks no read and no write of a run, so the scan has no statement
-- timeout. A row the columns of 00007 hold is NULL or written by the server, so none fails.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = 0;

ALTER TABLE runs VALIDATE CONSTRAINT runs_tree_files_nonnegative;
ALTER TABLE runs VALIDATE CONSTRAINT runs_tree_bytes_nonnegative;
ALTER TABLE runs VALIDATE CONSTRAINT runs_tree_submodules_nonnegative;
