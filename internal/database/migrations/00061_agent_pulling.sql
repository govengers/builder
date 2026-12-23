-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The images an agent's newest pool report says it pulls or is to pull (B145), for the Fleet page;
-- empty without a connection. A column with a constant default rewrites nothing.
ALTER TABLE agents ADD COLUMN pulling text[] NOT NULL DEFAULT '{}';
