-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- What the reuse of unit results needs (B122): a units run's trust as it was queued (B114; none
-- replays nothing),
-- whether it executed all as the full run of the day (B160), a stored result's counts, which its summarised tests cannot give, and on a
-- red attempt the run whose stored green of the same key it contradicts.
ALTER TABLE runs ADD COLUMN trust text, ADD COLUMN full_of_day boolean NOT NULL DEFAULT false;
ALTER TABLE run_units ADD COLUMN contradicted_run uuid;
ALTER TABLE unit_results ADD COLUMN passed bigint NOT NULL DEFAULT 0, ADD COLUMN skipped bigint NOT NULL DEFAULT 0;

-- +goose Down
-- squawk-ignore ban-drop-column
ALTER TABLE unit_results DROP COLUMN passed, DROP COLUMN skipped;
-- squawk-ignore ban-drop-column
ALTER TABLE run_units DROP COLUMN contradicted_run;
-- squawk-ignore ban-drop-column
ALTER TABLE runs DROP COLUMN trust, DROP COLUMN full_of_day;
