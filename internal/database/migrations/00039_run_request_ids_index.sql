-- +goose NO TRANSACTION
-- +goose Up
-- squawk-ignore-file ban-concurrent-index-creation-in-transaction
-- (goose runs this file outside a transaction; squawk assumes one for every file)

-- One run per key, project and request id (design B131): the insert of a request whose request id
-- the key already used for the project meets this index and answers that run instead. Built
-- without blocking the writes of runs (DAT-006); a failed build leaves an invalid index, which the
-- drop removes when the migration runs again.
SET lock_timeout = '5s';
SET statement_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS runs_request_id;
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS runs_request_id ON runs (requested_by, project_id, request_id) WHERE request_id IS NOT NULL;
RESET lock_timeout;
RESET statement_timeout;
