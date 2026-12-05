-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The Insights page's rollups (design B118): per day of the server's TIME_ZONE and per scope (every
-- project, uuid.Nil, and each project), what the fact records of that day add up to. Written by the
-- fact service after its batches, never on a run's path (B41); small: a few rows a day.
CREATE TABLE run_rollups (
    day                         date NOT NULL,
    project_id                  uuid NOT NULL, -- 00000000-0000-0000-0000-000000000000: every project
    project                     text NOT NULL, -- '' for every project
    runs                        bigint NOT NULL CHECK (runs >= 0),
    green                       bigint NOT NULL CHECK (green >= 0),
    red                         bigint NOT NULL CHECK (red >= 0),
    errored                     bigint NOT NULL CHECK (errored >= 0),
    replayed                    bigint NOT NULL CHECK (replayed >= 0),
    saved_seconds               bigint NOT NULL CHECK (saved_seconds >= 0),
    time_to_verdict_median_ms   bigint,
    time_to_verdict_p90_ms      bigint,
    -- per stage of B8, of the executed (not replayed) runs: {"<stage>": {"milliseconds": n, "runs": n}}
    stages                      jsonb NOT NULL,
    fix_loops                   bigint NOT NULL CHECK (fix_loops >= 0),
    fix_loop_seconds            bigint NOT NULL CHECK (fix_loop_seconds >= 0),
    fix_loop_median_seconds     bigint,
    abandoned_loops             bigint NOT NULL CHECK (abandoned_loops >= 0),
    PRIMARY KEY (project_id, day)
);
-- The Insights read of every project by name: a project's rows by its name, which never changes (B60).
CREATE INDEX run_rollups_project_day ON run_rollups (project, day);

-- The fix loops' state per project and recipe at the end of each day that changed it (B118): when
-- the loop open then began, NULL when none was open. A day's rollup starts from the latest state
-- before it, so it never reads the facts of earlier days.
CREATE TABLE run_rollup_states (
    day         date NOT NULL,
    project_id  uuid NOT NULL,
    project     text NOT NULL,
    recipe      text NOT NULL,
    open_since  timestamptz,
    PRIMARY KEY (project_id, recipe, day)
);

-- The days whose facts changed since their rollups were computed (B118), by the UTC day of the
-- facts (their partition): marked in the same transaction as the change (a batch of facts, a late
-- one, the catch-up, the attach of a staged partition), cleared only in the transaction that
-- replaces the rollups of every day of the time zone the UTC day overlaps, and only the mark that
-- pass read: one set again meanwhile carries a later marked_at and stays. A crash between the two
-- loses nothing.
CREATE TABLE run_rollup_dirty_days (
    utc_day    date PRIMARY KEY,
    marked_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- The last day whose rollups are final, and the time zone they were computed in; one row. A day
-- after it is computed again with the next pass, and a changed TIME_ZONE computes them all again.
CREATE TABLE run_rollups_through (
    id         boolean PRIMARY KEY DEFAULT true CHECK (id),
    day        date NOT NULL,
    time_zone  text NOT NULL
);

-- The fact retention keeps every UTC partition that overlaps a retained day of the server's
-- TIME_ZONE (B118): first_day, computed by the server, is the UTC day that holds the start of the
-- oldest retained local day. In a zone east of UTC that is the UTC day before it, so the first
-- hours of that local day are kept; the days-based functions of 00012 measured the retention in
-- UTC days and dropped them.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_days_due(days_ahead integer, first_day date) RETURNS SETOF date
    LANGUAGE sql STABLE AS $$
    SELECT due.day FROM (
        SELECT DISTINCT finished_on AS day FROM run_facts_default WHERE finished_on >= first_day
        UNION
        SELECT (now() AT TIME ZONE 'UTC')::date + offset_days FROM generate_series(0, days_ahead) AS offset_days
        UNION
        SELECT day FROM run_facts_staged
    ) AS due
    WHERE due.day >= first_day
      AND NOT builder_run_facts_attached('run_facts_' || to_char(due.day, 'YYYYMMDD'))
    ORDER BY due.day
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_delete_expired(first_day date, batch_size integer) RETURNS integer
    LANGUAGE sql AS $$
    WITH deleted AS (
        DELETE FROM run_facts_default WHERE ctid IN (
            SELECT ctid FROM run_facts_default WHERE finished_on < first_day LIMIT batch_size)
        RETURNING 1)
    SELECT count(*)::integer FROM deleted
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_expired(first_day date, max_drops integer) RETURNS SETOF text
    LANGUAGE sql STABLE AS $$
    SELECT child.relname::text
    FROM pg_class AS child
    WHERE child.relname ~ '^run_facts_[0-9]{8}$' AND child.relkind = 'r'
      AND child.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = 'run_facts'::regclass)
      AND to_date(substring(child.relname from 11), 'YYYYMMDD') < first_day
    ORDER BY child.relname
    LIMIT max_drops
$$;
-- +goose StatementEnd

DROP FUNCTION builder_run_facts_days_due(integer, integer);
DROP FUNCTION builder_run_facts_delete_expired(integer, integer);
DROP FUNCTION builder_run_facts_expired(integer, integer);
