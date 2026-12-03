-- +goose NO TRANSACTION
-- +goose Up
-- squawk-ignore-file ban-concurrent-index-creation-in-transaction
-- (goose runs this file outside a transaction; squawk assumes one for every file)

-- The totals of a tree by the tree (design B92): intake counts a pushed tree from the totals of
-- its parent base's tree, which any counted run of that tree carries. Built without blocking the
-- writes of runs (DAT-006); a failed build leaves an invalid index, which the drop removes when the
-- migration runs again.
SET lock_timeout = '5s';
SET statement_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS runs_project_id_tree_hash_counted;
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_project_id_tree_hash_counted ON runs (project_id, tree_hash) WHERE tree_files IS NOT NULL;
RESET lock_timeout;
RESET statement_timeout;

