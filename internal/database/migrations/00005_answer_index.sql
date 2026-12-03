-- +goose NO TRANSACTION
-- +goose Up
-- Session settings: there is no transaction for SET LOCAL.
SET lock_timeout = '5s';
SET statement_timeout = '600s';
-- The one read that answers a run from the record (design B74): the newest executed run of a
-- project with that tree, image digest, workspace commit and execution policy that the recipe
-- judged green or red; the recipe's command, kind and timeout are compared on the few rows this
-- finds. Concurrently, so the runs
-- table stays writable while it builds. A build that failed (the lock timeout, which also bounds
-- its wait for older transactions) leaves an invalid index behind: it is dropped first, so the
-- next attempt builds it anew instead of keeping the invalid one.
-- goose runs this file outside a transaction (NO TRANSACTION above)
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS runs_answer;
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_answer
    ON runs (project_id, tree_hash, image_digest, workspace_commit, execution_policy, judged_order DESC)
    WHERE state = 'finished' AND verdict IN ('green', 'red') AND answered_from IS NULL AND judged_order IS NOT NULL;
RESET lock_timeout;
RESET statement_timeout;
