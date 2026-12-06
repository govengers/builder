-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A recipe runs a command or is cut into units (design B119), exactly one of the two: the
-- canonical JSON of its units declaration (model.Units.Canonical, B130), bounded like the rest of
-- a recipe. A run copies it with the recipe (B61). The constraints are checked for new rows at
-- once and validated for the existing ones in 00033, which takes no lock that blocks writes.
-- the command is null exactly when units are set (the CHECK below); the server, the only client, reads both
-- squawk-ignore ban-drop-not-null
ALTER TABLE recipes ALTER COLUMN command DROP NOT NULL;
ALTER TABLE recipes ADD COLUMN units jsonb;
ALTER TABLE recipes ADD CONSTRAINT recipes_command_or_units
    CHECK ((command IS NULL) <> (units IS NULL) AND (units IS NULL OR octet_length(units::text) <= 65536)) NOT VALID;

-- squawk-ignore ban-drop-not-null
ALTER TABLE runs ALTER COLUMN command DROP NOT NULL;
ALTER TABLE runs ADD COLUMN units jsonb;
ALTER TABLE runs ADD CONSTRAINT runs_command_or_units
    CHECK ((command IS NULL) <> (units IS NULL) AND (units IS NULL OR octet_length(units::text) <= 65536)) NOT VALID;
