-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- run_unit_logs holds the whole state of a units run's own log (design B128): a row from the run's
-- build or first unit on. length is how many bytes of the file count, build_done that the build's
-- share is in, settled that nothing more comes. The log is owed until then.
CREATE TABLE run_unit_logs (
    run_id     uuid PRIMARY KEY REFERENCES runs (id) ON DELETE NO ACTION,
    length     bigint NOT NULL DEFAULT 0 CHECK (length >= 0),
    build_done boolean NOT NULL DEFAULT false,
    settled    boolean NOT NULL DEFAULT false
);

-- The owed logs, what a leader lists.
CREATE INDEX run_unit_logs_owed ON run_unit_logs (run_id) WHERE NOT settled;

-- A units run under way as the server is updated owes its log from here on: its build is given
-- out already, so nothing else would add its row. A finished run owes none: no server before this
-- one wrote a units run's own log. A run without a build yet gets its row with it. Read from the
-- runs not ended alone, one row per run whatever its units.
INSERT INTO run_unit_logs (run_id)
SELECT runs.id FROM runs
WHERE runs.state IN ('waiting', 'queued', 'running') AND runs.units IS NOT NULL
    AND EXISTS (SELECT 1 FROM assignments WHERE assignments.run_id = runs.id);

-- run_unit_lines holds the unit attempts whose line is in their run's log. A table of its own: a
-- line written wakes no live read of the units.
CREATE TABLE run_unit_lines (
    run_id  uuid NOT NULL,
    unit    text NOT NULL,
    attempt bigint NOT NULL,
    PRIMARY KEY (run_id, unit, attempt),
    FOREIGN KEY (run_id, unit, attempt) REFERENCES run_units (run_id, unit, attempt) ON DELETE NO ACTION
);

-- +goose Down
-- squawk-ignore ban-drop-table
DROP TABLE run_unit_lines;
-- squawk-ignore ban-drop-table
DROP TABLE run_unit_logs;
