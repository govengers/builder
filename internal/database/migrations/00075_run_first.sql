-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A run whose requester asked that it go first within its project (design B174): its waiting work
-- takes its turn there as if queued earlier. A part has its split run's. A constant default, so
-- the column is added to the catalogue only.
ALTER TABLE runs ADD COLUMN first_in_project boolean NOT NULL DEFAULT false;
