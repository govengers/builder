-- +goose NO TRANSACTION
-- +goose Up
-- Session settings: there is no transaction for SET LOCAL.
SET lock_timeout = '5s';
SET statement_timeout = '600s';
-- The one read that answers a run from the record (design B74): the newest executed green run of
-- a project with that tree and image digest; the recipe's command, kind and timeout are compared
-- on the few rows this finds. Concurrently, so the runs table stays writable while it builds.
-- goose runs this file outside a transaction (NO TRANSACTION above)
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_answer
    ON runs (project_id, tree_hash, image_digest, finished_at DESC)
    WHERE state = 'finished' AND verdict = 'green' AND answered_from IS NULL;
RESET lock_timeout;
RESET statement_timeout;
