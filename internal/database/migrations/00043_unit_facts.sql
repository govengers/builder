-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The fact records of a units run's units and tests (design B41, B129), partitioned by UTC day as
-- run_facts is and kept by the same maintenance (00040's builder_facts_*): a day's table
-- <table>_YYYYMMDD, the default partition <table>_default whose staged days' rows the reroute
-- trigger sends into their table, the staged marks <table>_staged. Every row carries its run's
-- finished_on, the day of its verdict, not its own: a run's facts share one day, so the retention
-- drops them together and the catch-up stays per run (a run fact means its units' facts were written
-- with it, in one transaction). A unit is its package's import path, as assignments.unit (00040's
-- successor) and the run's units key it; its directory is a column.

-- unit_attempt_facts: one row per decided attempt of a unit (run_units' decided rows), executed,
-- decided from the build's report, replayed or attached; a cancelled attempt has none.
CREATE TABLE unit_attempt_facts (
    run_id                  uuid NOT NULL,
    finished_on             date NOT NULL,
    finished_at             timestamptz NOT NULL,
    project_id              uuid NOT NULL,
    project                 text NOT NULL,
    recipe                  text NOT NULL,
    unit                    text NOT NULL CHECK (unit <> '' AND octet_length(unit) <= 4096),
    directory               text NOT NULL CHECK (octet_length(directory) <= 4096),
    attempt                 bigint NOT NULL CHECK (attempt > 0),
    -- build: decided from the build's report (a compile red, a candidate it did not report)
    source                  text NOT NULL CHECK (source IN ('executed', 'build', 'replayed', 'attached')),
    outcome                 text NOT NULL CHECK (outcome IN ('green', 'red', 'errored')),
    -- an executed attempt's command; none for one decided from the build's report
    duration_milliseconds   bigint CHECK (duration_milliseconds >= 0),
    retry                   boolean NOT NULL,
    -- until W14 the flaky notices live here and nowhere else (B129)
    -- invalid-name: a unit whose import path or directory was not valid UTF-8 or held a NUL, decided
    -- red at once and named quoted (strconv.QuoteToASCII) in run_units and here
    notice                  text CHECK (notice IN ('compile-failed', 'no-report', 'not-cached', 'invalid-name', 'stored-red', 'flaky')),
    -- none for a unit that never ran: a compile failure, a package the build did not report
    full_key                bytea CHECK (octet_length(full_key) = 32),
    -- an executed attempt's assignment and the agent that ran it
    assignment_id           uuid,
    agent_id                uuid,
    agent_session           uuid,
    -- the attempt's wait for an agent, from the unit's queueing to its assignment
    queue_milliseconds      bigint,
    -- the assignment's stages (B8, B99): the leader's deliver and report, the agent's own
    deliver_milliseconds    bigint,
    fetch_milliseconds      bigint,
    claim_milliseconds      bigint,
    fixtures_milliseconds   bigint,
    apply_milliseconds      bigint,
    handoff_milliseconds    bigint,
    command_milliseconds    bigint,
    collect_milliseconds    bigint,
    report_milliseconds     bigint,
    -- the tests B123's bound left out of the attempt's list, and so of test_facts
    tests_omitted           bigint NOT NULL DEFAULT 0 CHECK (tests_omitted >= 0),
    CHECK ((source = 'executed') = (assignment_id IS NOT NULL)),
    PRIMARY KEY (finished_on, run_id, unit, attempt)
) PARTITION BY RANGE (finished_on);

CREATE TABLE unit_attempt_facts_default PARTITION OF unit_attempt_facts DEFAULT;

CREATE TABLE unit_attempt_facts_staged (
    day date PRIMARY KEY
);

CREATE TRIGGER unit_attempt_facts_default_reroute BEFORE INSERT ON unit_attempt_facts_default
    FOR EACH ROW EXECUTE FUNCTION builder_facts_reroute('unit_attempt_facts');

-- test_facts: one row per test of an executed attempt ("per executed test", B129).
CREATE TABLE test_facts (
    run_id                  uuid NOT NULL,
    finished_on             date NOT NULL,
    project_id              uuid NOT NULL,
    unit                    text NOT NULL CHECK (unit <> '' AND octet_length(unit) <= 4096),
    attempt                 bigint NOT NULL CHECK (attempt > 0),
    test                    text NOT NULL CHECK (test <> '' AND octet_length(test) <= 4096),
    outcome                 text NOT NULL CHECK (outcome IN ('pass', 'fail', 'skip')),
    duration_milliseconds   bigint NOT NULL CHECK (duration_milliseconds >= 0),
    PRIMARY KEY (finished_on, run_id, unit, attempt, test)
) PARTITION BY RANGE (finished_on);

CREATE TABLE test_facts_default PARTITION OF test_facts DEFAULT;

CREATE TABLE test_facts_staged (
    day date PRIMARY KEY
);

CREATE TRIGGER test_facts_default_reroute BEFORE INSERT ON test_facts_default
    FOR EACH ROW EXECUTE FUNCTION builder_facts_reroute('test_facts');

-- A staged day's rows are left out of the staged rows while the default partition still holds the
-- same row, matched on the parent's primary key: 00040 matched on run_id, right for run_facts (one
-- row per run, its key (finished_on, run_id), so its behaviour is unchanged) but not for these
-- tables, many rows per run, whose rows a drain moves in batches: a run's moved rows would hide
-- while some of its rows still wait in the default partition.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION builder_facts_staged_rows(parent anyelement) RETURNS SETOF anyelement
    LANGUAGE plpgsql STABLE AS $$
DECLARE
    home constant text := current_schema();
    name text;
    table_oid oid;
    same_row text;
    staged date;
    partition regclass;
BEGIN
    SELECT class.relname, class.oid INTO name, table_oid FROM pg_catalog.pg_type AS type JOIN pg_catalog.pg_class AS class ON class.oid = type.typrelid
    WHERE type.oid = pg_typeof(parent) AND class.relkind = 'p';
    IF name IS NULL THEN
        RAISE EXCEPTION 'not the row of a partitioned table: %', pg_typeof(parent);
    END IF;
    SELECT string_agg(format('caught.%1$I = staged.%1$I', attribute.attname), ' AND ' ORDER BY attribute.attnum) INTO same_row
    FROM pg_catalog.pg_index AS key JOIN pg_catalog.pg_attribute AS attribute
        ON attribute.attrelid = key.indrelid AND attribute.attnum = ANY (key.indkey)
    WHERE key.indrelid = table_oid AND key.indisprimary;
    IF same_row IS NULL THEN
        RAISE EXCEPTION 'no primary key: %', name;
    END IF;
    FOR staged IN EXECUTE format('SELECT day FROM %I.%I ORDER BY day', home, name || '_staged') LOOP
        partition := to_regclass(format('%I.%I', home, name || '_' || to_char(staged, 'YYYYMMDD')));
        IF partition IS NOT NULL AND pg_partition_root(partition) IS NULL
           AND EXISTS (SELECT FROM pg_catalog.pg_class WHERE oid = partition AND relkind = 'r' AND relnamespace = quote_ident(home)::regnamespace) THEN
            RETURN QUERY EXECUTE format('SELECT * FROM %I.%I AS staged WHERE NOT EXISTS (SELECT FROM %I.%I AS caught WHERE %s)',
                home, name || '_' || to_char(staged, 'YYYYMMDD'), home, name || '_default', same_row);
        END IF;
    END LOOP;
END;
$$;
-- +goose StatementEnd

-- What a reader of the facts reads: each table and its staged days, through a function of its own
-- that runs as its owner with the schema pinned, as builder_run_facts_staged_rows does (00012,
-- 00040); a reader role is granted SELECT on the view and EXECUTE on the function, nothing else.
-- +goose StatementBegin
DO $do$
DECLARE
    fact text;
BEGIN
    FOREACH fact IN ARRAY ARRAY['unit_attempt_facts', 'test_facts'] LOOP
        EXECUTE format($create$CREATE FUNCTION %2$I() RETURNS SETOF %1$I.%3$I
            LANGUAGE plpgsql STABLE SECURITY DEFINER AS $body$
        BEGIN
            RETURN QUERY SELECT * FROM %1$I.builder_facts_staged_rows(NULL::%1$I.%3$I);
        END;
        $body$$create$, current_schema(), 'builder_' || fact || '_staged_rows', fact);
        EXECUTE format('ALTER FUNCTION %I() SET search_path = %I, pg_temp', 'builder_' || fact || '_staged_rows', current_schema());
        EXECUTE format('REVOKE EXECUTE ON FUNCTION %I() FROM PUBLIC', 'builder_' || fact || '_staged_rows');
        EXECUTE format('CREATE VIEW %I AS SELECT * FROM %I UNION ALL SELECT * FROM %I()', fact || '_all', fact, 'builder_' || fact || '_staged_rows');
    END LOOP;
END;
$do$;
-- +goose StatementEnd
