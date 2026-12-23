-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '10min';

ALTER TABLE assignments VALIDATE CONSTRAINT assignments_load;
ALTER TABLE runs VALIDATE CONSTRAINT runs_load;
