-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The only projects an agent key may take work of, by name (design B175), NULL for every project,
-- as every key until now. A column without a default rewrites nothing. The check is added NOT
-- VALID; 00077 validates it.
ALTER TABLE api_keys ADD COLUMN projects text[];
ALTER TABLE api_keys ADD CONSTRAINT api_keys_projects_check
    CHECK (projects IS NULL OR (role = 'agent' AND cardinality(projects) BETWEEN 1 AND 100)) NOT VALID;
