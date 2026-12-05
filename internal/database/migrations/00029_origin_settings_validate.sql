-- +goose Up
-- Validates the checks of 00028 (DAT-006) under a SHARE UPDATE EXCLUSIVE lock, which blocks no
-- read and no write of a project. Every row holds the columns' defaults or values the server wrote.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = 0;

ALTER TABLE projects VALIDATE CONSTRAINT projects_default_branch_length;
ALTER TABLE projects VALIDATE CONSTRAINT projects_protected_branches_bound;
ALTER TABLE projects VALIDATE CONSTRAINT projects_warm_recipes_bound;
ALTER TABLE projects VALIDATE CONSTRAINT projects_origin_generations_nonnegative;
