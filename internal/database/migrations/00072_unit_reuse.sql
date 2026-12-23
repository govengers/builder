-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- What the reuse of unit results needs (B122): a units run's trust as it was queued (B114; none
-- reads as snapshot), a stored result's counts, which its summarised tests cannot give, and on a
-- red attempt the run whose stored green of the same key it contradicts.
ALTER TABLE runs ADD COLUMN trust text;
ALTER TABLE run_units ADD COLUMN contradicted_run uuid;
ALTER TABLE unit_results ADD COLUMN passed bigint NOT NULL DEFAULT 0, ADD COLUMN skipped bigint NOT NULL DEFAULT 0;

-- +goose Down
-- squawk-ignore ban-drop-column
ALTER TABLE unit_results DROP COLUMN passed, DROP COLUMN skipped;
-- squawk-ignore ban-drop-column
ALTER TABLE run_units DROP COLUMN contradicted_run;
-- squawk-ignore ban-drop-column
ALTER TABLE runs DROP COLUMN trust;
