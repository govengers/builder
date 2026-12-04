-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The stages of a run (design B8): the times the server passed each boundary it sees, and what
-- it measured on the way, written with the transitions that exist (B5). NULL is a stage the run
-- never reached. Adding nullable columns without a default rewrites nothing.
ALTER TABLE runs
    ADD COLUMN push_began_at       timestamptz,
    ADD COLUMN push_received_at    timestamptz,
    ADD COLUMN pack_bytes          bigint CHECK (pack_bytes >= 0),
    ADD COLUMN pack_objects        bigint CHECK (pack_objects >= 0),
    ADD COLUMN slot_granted_at     timestamptz,
    ADD COLUMN checkout_began_at   timestamptz,
    ADD COLUMN checkout_ended_at   timestamptz,
    ADD COLUMN checkout_files      bigint CHECK (checkout_files >= 0),
    ADD COLUMN checkout_bytes      bigint CHECK (checkout_bytes >= 0),
    ADD COLUMN sandbox_prepared_at timestamptz,
    ADD COLUMN image_ready_at      timestamptz,
    ADD COLUMN network_created_at  timestamptz,
    ADD COLUMN container_created_at timestamptz,
    ADD COLUMN sandbox_created_at  timestamptz,
    ADD COLUMN command_started_at  timestamptz,
    ADD COLUMN command_ended_at    timestamptz,
    ADD COLUMN sandbox_removed_at  timestamptz,
    ADD COLUMN log_bytes           bigint CHECK (log_bytes >= 0),
    -- the version of the server that executed the run, or recorded its end
    ADD COLUMN server_version      text CHECK (server_version <> '' AND octet_length(server_version) <= 100);

-- run_facts holds one row per finished run (design B41), written after its verdict is out, never
-- before it: the dimensions of the run and the measures of its stages, for the questions the
-- live record does not answer cheaply (how fast, how often red, over a year). Partitioned by the
-- UTC day the run finished; builder_run_facts_maintain creates the days ahead and drops the days
-- past the retention. A row is never updated: the run it describes ended.
CREATE TABLE run_facts (
    run_id                  uuid NOT NULL,
    finished_on             date NOT NULL,
    finished_at             timestamptz NOT NULL,
    project_id              uuid NOT NULL,
    project                 text NOT NULL,
    recipe                  text NOT NULL,
    kind                    text NOT NULL CHECK (kind IN ('check', 'full')),
    requested_by            uuid NOT NULL,
    verdict                 text NOT NULL CHECK (verdict IN ('green', 'red', 'errored')),
    -- An answered run (B74) was not executed: answered_from is the executed run whose verdict it
    -- took, saved_seconds that run's execution time; it has no slot, checkout, sandbox or command
    -- stage, and its record stage runs from its queue to the answer.
    replayed                boolean NOT NULL,
    answered_from           uuid,
    saved_seconds           bigint,
    image_digest            text,
    server_version          text,
    -- the milliseconds of each stage of design B8 (model.AllStages); NULL for a stage the run did not end
    request_milliseconds    bigint,
    push_milliseconds       bigint,
    intake_milliseconds     bigint,
    queue_milliseconds      bigint,
    slot_milliseconds       bigint,
    checkout_milliseconds   bigint,
    prepare_milliseconds    bigint,
    image_milliseconds      bigint,
    network_milliseconds    bigint,
    container_milliseconds  bigint,
    events_milliseconds     bigint,
    start_milliseconds      bigint,
    launch_milliseconds     bigint,
    command_milliseconds    bigint,
    remove_milliseconds     bigint,
    record_milliseconds     bigint,
    verdict_milliseconds    bigint NOT NULL, -- from the request to the verdict
    pack_bytes              bigint,
    pack_objects            bigint,
    checkout_files          bigint,
    checkout_bytes          bigint,
    log_bytes               bigint,
    PRIMARY KEY (finished_on, run_id)
) PARTITION BY RANGE (finished_on);

-- The rows of a day without its partition, so a write never fails on a missed maintenance.
CREATE TABLE run_facts_default PARTITION OF run_facts DEFAULT;

-- The maintenance of run_facts, in steps a caller runs one transaction each, committed one after
-- the other, so it is bounded and resumable at any point (FactRepository.Maintain holds one
-- session's advisory lock around them, so one maintenance runs at a time). The partitions are UTC
-- days. A day the default partition caught rows of is staged before it is attached:
--   1. stage: the day's table is created, not attached, and the day is marked in run_facts_staged;
--      from then on a row of that day routed to the default partition goes into the day's table
--      instead (builder_run_facts_reroute), so no new row of it lands where the attach must check;
--   2. drain: the day's rows the default partition holds move into the day's table in batches;
--   3. seal: once at most seal_rows of them are left, they move and the default partition gets a
--      CHECK that excludes the day, NOT VALID (a short lock, no scan);
--   4. validate: VALIDATE CONSTRAINT scans the default partition under SHARE UPDATE EXCLUSIVE,
--      which writers pass;
--   5. attach: ATTACH PARTITION, which skips both scans: "It is possible to avoid this scan by
--      adding a valid CHECK constraint to the table that allows only rows satisfying the desired
--      partition constraint", and for the default partition "This scan, like the scan of the new
--      partition, can be avoided if an appropriate CHECK constraint is present" (PostgreSQL 18,
--      ALTER TABLE, ATTACH PARTITION); then the default partition's CHECK and the mark go.
-- While a day is staged its facts are in its table: the catch-up counts a staged day as holding
-- its facts (ListRunsWithoutFacts), and readers read run_facts_all, run_facts with the staged days.
-- Expired rows of the default partition go in batches of their own, whatever an attach does.

-- The days whose table is staged: created, not attached yet.
CREATE TABLE run_facts_staged (
    day date PRIMARY KEY
);

-- builder_run_facts_attached answers whether the day's table is a partition of run_facts.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_attached(partition text) RETURNS boolean
    LANGUAGE sql STABLE AS $$
    SELECT EXISTS (SELECT FROM pg_inherits WHERE inhparent = 'run_facts'::regclass AND inhrelid = to_regclass(partition))
$$;
-- +goose StatementEnd

-- builder_run_facts_reroute writes a row of a staged day, routed to the default partition, into
-- the day's table instead: one lookup of the mark per row the default partition takes, which only
-- a day without its partition sends there.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_reroute() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM run_facts_staged WHERE day = NEW.finished_on) THEN
        EXECUTE format('INSERT INTO %I SELECT ($1).* ON CONFLICT DO NOTHING', 'run_facts_' || to_char(NEW.finished_on, 'YYYYMMDD'))
            USING NEW;
        RETURN NULL;
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER run_facts_default_reroute BEFORE INSERT ON run_facts_default
    FOR EACH ROW EXECUTE FUNCTION builder_run_facts_reroute();

-- builder_run_facts_staged_rows are the rows of every staged day's table that are not a partition
-- yet, each fact once:
--   - A fact written again after its day was staged and before its row left the default
--     partition (a retry, the catch-up) is in both tables until the drain; the copy in the default
--     partition is the one run_facts shows, so the day's table leaves it out.
--   - Whether a day's table is a partition is read from the current catalog (pg_partition_root),
--     as the planner reads run_facts' partitions, not from this query's snapshot: a transaction
--     whose snapshot predates an attach still sees the mark, and counting the day here too would
--     count it twice. The one window left: a statement planned before an attach commits and run
--     after it (READ COMMITTED takes a new snapshot without the mark) sees the day in neither
--     place and misses it; the next statement sees it.
--   - It runs as its owner (SECURITY DEFINER): a reader role reads it with SELECT on run_facts_all
--     and EXECUTE on it (revoked from PUBLIC below), without grants on run_facts_staged and on
--     every day's table. Every relation it reads is named with the schema it was created in
--     (current_schema() under its pinned search_path), and a day's table counts only as an
--     ordinary table of that schema: a caller's temporary relation never stands in for one, even
--     where the caller's snapshot still holds the mark of a day whose table retention dropped.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_staged_rows() RETURNS SETOF run_facts
    LANGUAGE plpgsql STABLE SECURITY DEFINER AS $$
DECLARE
    home constant text := current_schema();
    staged date;
    partition regclass;
BEGIN
    FOR staged IN EXECUTE format('SELECT day FROM %I.run_facts_staged ORDER BY day', home) LOOP
        partition := to_regclass(format('%I.%I', home, 'run_facts_' || to_char(staged, 'YYYYMMDD')));
        IF partition IS NOT NULL AND pg_partition_root(partition) IS NULL
           AND EXISTS (SELECT FROM pg_catalog.pg_class WHERE oid = partition AND relkind = 'r' AND relnamespace = quote_ident(home)::regnamespace) THEN
            RETURN QUERY EXECUTE format('SELECT * FROM %I.%I AS staged WHERE NOT EXISTS ('
                'SELECT FROM %I.run_facts_default AS caught WHERE caught.finished_on = staged.finished_on AND caught.run_id = staged.run_id)',
                home, 'run_facts_' || to_char(staged, 'YYYYMMDD'), home);
        END IF;
    END LOOP;
END;
$$;
-- +goose StatementEnd

-- The search_path is the schema the migration ran in, pg_temp last; only a reader role granted it
-- runs the function.
-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION builder_run_facts_staged_rows() SET search_path = %I, pg_temp', current_schema());
END;
$$;
-- +goose StatementEnd
REVOKE EXECUTE ON FUNCTION builder_run_facts_staged_rows() FROM PUBLIC;

-- run_facts_all is what a reader of the fact records reads: run_facts and the staged days.
CREATE VIEW run_facts_all AS
    SELECT * FROM run_facts
    UNION ALL
    SELECT * FROM builder_run_facts_staged_rows();

-- builder_run_facts_days_due answers the days whose partition is not attached yet: today and
-- days_ahead after it, every retained day whose rows the default partition caught, and every
-- retained day that is staged.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_days_due(days_ahead integer, retention_days integer) RETURNS SETOF date
    LANGUAGE sql STABLE AS $$
    SELECT due.day FROM (
        SELECT DISTINCT finished_on AS day FROM run_facts_default
        WHERE finished_on >= (now() AT TIME ZONE 'UTC')::date - retention_days
        UNION
        SELECT (now() AT TIME ZONE 'UTC')::date + offset_days FROM generate_series(0, days_ahead) AS offset_days
        UNION
        SELECT day FROM run_facts_staged
    ) AS due
    WHERE due.day >= (now() AT TIME ZONE 'UTC')::date - retention_days
      AND NOT builder_run_facts_attached('run_facts_' || to_char(due.day, 'YYYYMMDD'))
    ORDER BY due.day
$$;
-- +goose StatementEnd

-- builder_run_facts_stage_day creates the day's table, not attached, with a CHECK that holds its
-- rows to the day, and marks the day staged; a day already attached is left alone.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_stage_day(day date) RETURNS void
    LANGUAGE plpgsql AS $$
DECLARE
    partition text := 'run_facts_' || to_char(day, 'YYYYMMDD');
BEGIN
    IF builder_run_facts_attached(partition) THEN
        RETURN;
    END IF;
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I (LIKE run_facts INCLUDING ALL, CONSTRAINT %I CHECK (finished_on >= %L AND finished_on < %L))',
        partition, partition || '_day', day, day + 1);
    INSERT INTO run_facts_staged (day) VALUES (day) ON CONFLICT DO NOTHING;
END;
$$;
-- +goose StatementEnd

-- builder_run_facts_drain_day moves at most batch_size of a staged day's rows from the default
-- partition into the day's table and answers how many it took.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_drain_day(day date, batch_size integer) RETURNS integer
    LANGUAGE plpgsql AS $$
DECLARE
    taken integer;
BEGIN
    IF NOT EXISTS (SELECT FROM run_facts_staged WHERE run_facts_staged.day = builder_run_facts_drain_day.day) THEN
        RETURN 0;
    END IF;
    EXECUTE format('WITH batch AS (SELECT ctid FROM run_facts_default WHERE finished_on = %L LIMIT %s), '
        'moved AS (DELETE FROM run_facts_default WHERE ctid IN (SELECT ctid FROM batch) RETURNING *), '
        'inserted AS (INSERT INTO %I SELECT * FROM moved ON CONFLICT DO NOTHING) '
        'SELECT count(*) FROM moved', day, batch_size, 'run_facts_' || to_char(day, 'YYYYMMDD')) INTO taken;
    RETURN taken;
END;
$$;
-- +goose StatementEnd

-- builder_run_facts_seal_day answers false while the default partition holds more than seal_rows
-- of the staged day's rows (more batches first); else it moves them and gives the default
-- partition a CHECK that excludes the day, NOT VALID: no scan, a short lock (parent first).
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_seal_day(day date, seal_rows integer) RETURNS boolean
    LANGUAGE plpgsql AS $$
DECLARE
    suffix text := to_char(day, 'YYYYMMDD');
    left_over integer;
BEGIN
    IF NOT EXISTS (SELECT FROM run_facts_staged WHERE run_facts_staged.day = builder_run_facts_seal_day.day) THEN
        RETURN false;
    END IF;
    SELECT count(*) INTO left_over FROM (SELECT FROM run_facts_default WHERE finished_on = day LIMIT seal_rows + 1) AS within_bound;
    IF left_over > seal_rows THEN
        RETURN false;
    END IF;
    LOCK TABLE ONLY run_facts IN SHARE UPDATE EXCLUSIVE MODE;
    LOCK TABLE run_facts_default IN EXCLUSIVE MODE;
    EXECUTE format('WITH moved AS (DELETE FROM run_facts_default WHERE finished_on = %L RETURNING *) '
        'INSERT INTO %I SELECT * FROM moved ON CONFLICT DO NOTHING', day, 'run_facts_' || suffix);
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'run_facts_default'::regclass AND conname = 'run_facts_default_not_' || suffix) THEN
        EXECUTE format('ALTER TABLE run_facts_default ADD CONSTRAINT %I CHECK (NOT (finished_on IS NOT NULL AND finished_on >= %L AND finished_on < %L)) NOT VALID',
            'run_facts_default_not_' || suffix, day, day + 1);
    END IF;
    RETURN true;
END;
$$;
-- +goose StatementEnd

-- builder_run_facts_validate_day validates the default partition's CHECK of a sealed day: a scan
-- under SHARE UPDATE EXCLUSIVE, which inserts pass.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_validate_day(day date) RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE format('ALTER TABLE run_facts_default VALIDATE CONSTRAINT %I', 'run_facts_default_not_' || to_char(day, 'YYYYMMDD'));
END;
$$;
-- +goose StatementEnd

-- builder_run_facts_attach_day attaches a sealed and validated day's table: both CHECKs spare
-- ATTACH its scans, so it holds its ACCESS EXCLUSIVE locks only for the catalog change. Then the
-- default partition's CHECK and the mark go; a day not sealed and validated yet is refused.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_attach_day(day date) RETURNS void
    LANGUAGE plpgsql AS $$
DECLARE
    suffix text := to_char(day, 'YYYYMMDD');
BEGIN
    IF builder_run_facts_attached('run_facts_' || suffix) THEN
        RETURN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'run_facts_default'::regclass
                   AND conname = 'run_facts_default_not_' || suffix AND convalidated) THEN
        RAISE EXCEPTION 'run_facts day % is not sealed and validated', day;
    END IF;
    LOCK TABLE ONLY run_facts IN SHARE UPDATE EXCLUSIVE MODE;
    EXECUTE format('ALTER TABLE run_facts ATTACH PARTITION %I FOR VALUES FROM (%L) TO (%L)', 'run_facts_' || suffix, day, day + 1);
    EXECUTE format('ALTER TABLE run_facts_default DROP CONSTRAINT %I', 'run_facts_default_not_' || suffix);
    DELETE FROM run_facts_staged WHERE run_facts_staged.day = builder_run_facts_attach_day.day;
END;
$$;
-- +goose StatementEnd

-- builder_run_facts_delete_expired deletes at most batch_size rows of the default partition
-- past the retention and answers how many.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_delete_expired(retention_days integer, batch_size integer) RETURNS integer
    LANGUAGE sql AS $$
    WITH deleted AS (
        DELETE FROM run_facts_default WHERE ctid IN (
            SELECT ctid FROM run_facts_default
            WHERE finished_on < (now() AT TIME ZONE 'UTC')::date - retention_days LIMIT batch_size)
        RETURNING 1)
    SELECT count(*)::integer FROM deleted
$$;
-- +goose StatementEnd

-- builder_run_facts_expired answers at most max_drops day tables, attached or staged, of days
-- before today minus retention_days, oldest first: a clock that jumped forward costs a few days a
-- run, never the table.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_expired(retention_days integer, max_drops integer) RETURNS SETOF text
    LANGUAGE sql STABLE AS $$
    SELECT child.relname::text
    FROM pg_class AS child
    WHERE child.relname ~ '^run_facts_[0-9]{8}$' AND child.relkind = 'r'
      AND child.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = 'run_facts'::regclass)
      AND to_date(substring(child.relname from 11), 'YYYYMMDD') < (now() AT TIME ZONE 'UTC')::date - retention_days
    ORDER BY child.relname
    LIMIT max_drops
$$;
-- +goose StatementEnd

-- builder_run_facts_drop drops one expired day's table by its name, which it checks, in a
-- transaction of its own, apart from the attaching, with the day's mark and default CHECK if it
-- was staged.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_drop(partition text) RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    IF partition !~ '^run_facts_[0-9]{8}$' THEN
        RAISE EXCEPTION 'not a day partition of run_facts: %', partition;
    END IF;
    -- The parent before the child, as every writer and builder_run_facts_attach_day take them.
    LOCK TABLE ONLY run_facts IN ACCESS EXCLUSIVE MODE;
    EXECUTE format('ALTER TABLE run_facts_default DROP CONSTRAINT IF EXISTS %I', 'run_facts_default_not_' || substring(partition from 11));
    DELETE FROM run_facts_staged WHERE day = to_date(substring(partition from 11), 'YYYYMMDD');
    EXECUTE format('DROP TABLE IF EXISTS %I', partition);
END;
$$;
-- +goose StatementEnd
