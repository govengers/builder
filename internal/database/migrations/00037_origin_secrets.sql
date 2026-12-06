-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A project's origin secrets (design B110), each sealed with govengers/auth's seal (EVT-006): the
-- credential of a private origin, bound to the origin's scheme, host and port, with when it was set
-- and when and why it was cleared; the webhook secret and the former one, valid until a time after
-- a rotation. Nullable columns without a default rewrite nothing.
ALTER TABLE projects
    ADD COLUMN origin_credential                 text,
    ADD COLUMN origin_credential_set_at          timestamptz,
    ADD COLUMN origin_credential_cleared_at      timestamptz,
    ADD COLUMN origin_credential_cleared_reason  text,
    ADD COLUMN origin_webhook_secret             text,
    ADD COLUMN origin_webhook_secret_rotated_at  timestamptz,
    ADD COLUMN origin_webhook_secret_former       text,
    ADD COLUMN origin_webhook_secret_former_until timestamptz;
