-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The projects check of 00076, validated apart so its scan takes no lock that blocks writes.
ALTER TABLE api_keys VALIDATE CONSTRAINT api_keys_projects_check;
