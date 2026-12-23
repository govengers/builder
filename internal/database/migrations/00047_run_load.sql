-- +goose Up
-- The load an agent measured on a run's command (B133): numbers only, null when unknown.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE assignments ADD COLUMN load jsonb;
ALTER TABLE runs ADD COLUMN load jsonb;
