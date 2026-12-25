-- +goose Up
-- A run its requester asked to go behind all other waiting work, of every project, also work
-- requested later (design B174). A part has its split run's.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE runs ADD COLUMN last_of_all boolean NOT NULL DEFAULT false;
