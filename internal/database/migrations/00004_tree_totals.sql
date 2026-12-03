-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The totals of a run's tree (design B71, B92), counted once at intake: its entries (every entry
-- `git ls-tree -r` lists), the bytes of their contents and its submodule entries. NULL for a run
-- that waits for its push and for every run from before this migration. Adding nullable columns
-- without a default rewrites nothing.
ALTER TABLE runs
    ADD COLUMN tree_files      bigint,
    ADD COLUMN tree_bytes      bigint,
    ADD COLUMN tree_submodules bigint;

-- No count is negative. Added NOT VALID, so the ACCESS EXCLUSIVE lock of this file scans no row
-- (DAT-006); the next migration validates the rows there are under a lock that blocks no write.
ALTER TABLE runs ADD CONSTRAINT runs_tree_files_nonnegative CHECK (tree_files >= 0) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_tree_bytes_nonnegative CHECK (tree_bytes >= 0) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_tree_submodules_nonnegative CHECK (tree_submodules >= 0) NOT VALID;
