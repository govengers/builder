-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- run_files holds, for every run that ended, when it ended and when housekeeping took its files:
-- its directory runs/<run id>/ with the log and its refs (design B75). A table of its own, not a
-- column of runs: runs is a live table whose every change the dispatcher reads, and a pass marks
-- thousands of runs. The partial index holds only the runs whose files are kept, so the pass reads
-- the oldest of them at a cost that does not grow with the history. The row of the run stays.
CREATE TABLE run_files (
    run_id    uuid PRIMARY KEY REFERENCES runs (id),
    ended_at  timestamptz NOT NULL,
    pruned_at timestamptz
);
CREATE INDEX run_files_retained ON run_files (ended_at, run_id) WHERE pruned_at IS NULL;

-- builder_run_ended records the end of a run in run_files, whatever statement ended it: every
-- path to finished or cancelled is covered by the database itself, an update of the state (the
-- executor's verdict, a cancel, and an answer from the record of B74, which moves a queued run to
-- finished) and an insert of a run that is ended already.
-- +goose StatementBegin
CREATE FUNCTION builder_run_ended() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO run_files (run_id, ended_at) VALUES (NEW.id, coalesce(NEW.finished_at, NEW.cancelled_at))
    ON CONFLICT (run_id) DO NOTHING;
    RETURN NULL;
END
$$;
-- +goose StatementEnd
CREATE TRIGGER runs_ended AFTER UPDATE OF state ON runs FOR EACH ROW
    WHEN (OLD.state IS DISTINCT FROM NEW.state AND NEW.state IN ('finished', 'cancelled'))
    EXECUTE FUNCTION builder_run_ended();
CREATE TRIGGER runs_inserted_ended AFTER INSERT ON runs FOR EACH ROW
    WHEN (NEW.state IN ('finished', 'cancelled'))
    EXECUTE FUNCTION builder_run_ended();

-- The runs that ended before these triggers get their rows from housekeeping, in bounded batches
-- before its first retention (B75): a backfill here would hold the trigger's lock on runs for as
-- long as the history takes.
