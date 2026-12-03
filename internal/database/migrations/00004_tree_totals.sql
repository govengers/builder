-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The totals of a run's tree (design B71, B92), counted once at intake: its entries (every entry
-- `git ls-tree -r` lists), the bytes of their contents and its submodule entries. NULL for a run
-- that waits for its push and for every run from before this migration. Adding nullable columns
-- without a default rewrites nothing.
ALTER TABLE runs
    ADD COLUMN tree_files      bigint CHECK (tree_files >= 0),
    ADD COLUMN tree_bytes      bigint CHECK (tree_bytes >= 0),
    ADD COLUMN tree_submodules bigint CHECK (tree_submodules >= 0);

