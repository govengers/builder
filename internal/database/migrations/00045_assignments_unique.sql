-- +goose NO TRANSACTION
-- +goose Up
-- squawk-ignore-file ban-concurrent-index-creation-in-transaction
-- (goose runs this file outside a transaction; squawk assumes one for every file)

-- One assignment per run, kind, unit and attempt (B123): a run has one build, and each attempt of a
-- unit one row; an M3 run has its one command. NULLS NOT DISTINCT, so a build's and a command's
-- empty unit and attempt count as equal. Built without blocking writes (DAT-006); the checks of
-- 00044 are validated here too, apart, so their scan blocks no write.
SET lock_timeout = '5s';
SET statement_timeout = 0;
-- an index a failed build left invalid is built again
DROP INDEX CONCURRENTLY IF EXISTS assignments_one_per_attempt;
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS assignments_one_per_attempt ON assignments (run_id, kind, unit, attempt) NULLS NOT DISTINCT;
ALTER TABLE assignments VALIDATE CONSTRAINT assignments_sandbox_kind;
ALTER TABLE assignments VALIDATE CONSTRAINT assignments_sandbox_id;
RESET lock_timeout;
RESET statement_timeout;
