-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A key whose green runs write the overlay caches' next generation (design B94), until W5b's
-- clean writer replaces it; an admin sets it. A constant default rewrites nothing (PostgreSQL
-- keeps it in the catalog).
ALTER TABLE api_keys ADD COLUMN cache_writer boolean NOT NULL DEFAULT false;
