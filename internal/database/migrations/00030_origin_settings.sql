-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A project's origin settings beside its URL (design B110): the default branch (required with an
-- https origin, which the server checks), the patterns of its protected branches (empty protects
-- the default branch alone), the recipes run ahead on a new head of the default branch, and the
-- two generations: the origin generation, raised by every change of the URL, the default branch,
-- the protected branches or the credential; the URL generation, raised only by a change of the URL
-- (B111's refs/origin/generation names it). A nullable column, and NOT NULL columns with a
-- constant default, rewrite nothing.
ALTER TABLE projects
    ADD COLUMN default_branch        text,
    ADD COLUMN protected_branches    text[] NOT NULL DEFAULT '{}',
    ADD COLUMN warm_recipes          text[] NOT NULL DEFAULT '{}',
    ADD COLUMN origin_generation     bigint NOT NULL DEFAULT 0,
    ADD COLUMN origin_url_generation bigint NOT NULL DEFAULT 0;

-- The bounds model.Project checks (DAT-007). Added NOT VALID, so this file's ACCESS EXCLUSIVE lock
-- scans no row (DAT-006); the next migration validates them under a lock that blocks no write.
ALTER TABLE projects ADD CONSTRAINT projects_default_branch_length
    CHECK (default_branch <> '' AND octet_length(default_branch) <= 255) NOT VALID;
ALTER TABLE projects ADD CONSTRAINT projects_protected_branches_bound
    CHECK (cardinality(protected_branches) <= 20) NOT VALID;
ALTER TABLE projects ADD CONSTRAINT projects_warm_recipes_bound
    CHECK (cardinality(warm_recipes) <= 5) NOT VALID;
ALTER TABLE projects ADD CONSTRAINT projects_origin_generations_nonnegative
    CHECK (origin_generation >= 0 AND origin_url_generation >= 0) NOT VALID;
