-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- An agent an admin declared gone (design B85, the mutation forgetAgent): the session it had
-- then and when. A later hello of that session is reconciled as a forgotten one's.
ALTER TABLE agents ADD COLUMN forgotten_session uuid;
ALTER TABLE agents ADD COLUMN forgotten_at timestamptz;
