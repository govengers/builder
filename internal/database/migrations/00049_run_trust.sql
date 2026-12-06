-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A run's trust (design B114), recorded with its queued move and never changed after: clean when
-- its tree is on a protected branch's first-parent chain the trust index covers, with the commit
-- and the branch that justify it; snapshot otherwise. A run queued before W5b has none and counts
-- as snapshot.
ALTER TABLE runs
    ADD COLUMN trust text,
    ADD COLUMN trust_commit text,
    ADD COLUMN trust_branch text;

-- NOT VALID: no scan of runs under this migration's lock; every existing row has none of the new
-- values, and 00050 validates them without blocking writes.
-- Every comparison is NULL-safe: a CHECK that evaluates to NULL passes.
ALTER TABLE runs ADD CONSTRAINT runs_trust CHECK (
    (trust IS NULL OR trust IS NOT DISTINCT FROM 'snapshot') AND trust_commit IS NULL AND trust_branch IS NULL
    OR trust IS NOT DISTINCT FROM 'clean'
        AND trust_commit IS NOT NULL AND trust_commit ~ '^[0-9a-f]{40}([0-9a-f]{24})?$'
        AND trust_branch IS NOT NULL AND octet_length(trust_branch) BETWEEN 1 AND 255
) NOT VALID;
