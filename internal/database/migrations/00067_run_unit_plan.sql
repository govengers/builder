-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- What a units run records beside its rows (B120, B124): the hash of the plan checked at its
-- queue, its first failure, written once, and how many of its packages its build left no unit of.
ALTER TABLE runs ADD COLUMN plan_sha256 bytea, ADD COLUMN first_failure jsonb,
    ADD COLUMN untested_packages bigint, ADD COLUMN excluded_packages bigint;

-- +goose Down
-- squawk-ignore ban-drop-column
ALTER TABLE runs DROP COLUMN plan_sha256, DROP COLUMN first_failure,
    -- squawk-ignore ban-drop-column
    DROP COLUMN untested_packages, DROP COLUMN excluded_packages;
