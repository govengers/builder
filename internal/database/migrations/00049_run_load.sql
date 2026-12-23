-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The load an agent measured on a run's command (B133): an object of numbers, null when unknown;
-- the numbers' ranges are checked where the leader parses them. Nullable columns without a default
-- rewrite nothing, and the checks are validated in 00048, apart, so no scan blocks a write.
ALTER TABLE assignments ADD COLUMN load jsonb;
ALTER TABLE runs ADD COLUMN load jsonb;
ALTER TABLE assignments ADD CONSTRAINT assignments_load CHECK (jsonb_typeof(load) = 'object') NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_load CHECK (jsonb_typeof(load) = 'object') NOT VALID;
