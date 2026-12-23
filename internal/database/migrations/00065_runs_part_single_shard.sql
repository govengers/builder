-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A part with a target is a shard also where one is enough (design B135): 1 of 1. The constraint
-- is checked for new rows at once and validated in 00066, which takes no lock that blocks writes.
ALTER TABLE runs DROP CONSTRAINT runs_part;
ALTER TABLE runs ADD CONSTRAINT runs_part CHECK (
    (parent_run IS NULL) = (part IS NULL)
    AND (shard_index IS NULL) = (shard_total IS NULL)
    AND (shard_total IS NULL OR (part IS NOT NULL AND shard_total BETWEEN 1 AND 32 AND shard_index BETWEEN 1 AND shard_total))
    AND (part_merged_at IS NULL OR parent_run IS NOT NULL)
) NOT VALID;
