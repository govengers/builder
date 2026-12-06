-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- The constraint 00049 added NOT VALID, validated now: VALIDATE CONSTRAINT scans runs under a
-- lock that lets reads and writes go on (DAT-006).
ALTER TABLE runs VALIDATE CONSTRAINT runs_trust;
