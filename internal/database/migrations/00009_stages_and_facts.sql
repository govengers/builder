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
-- days. A day's rows the default partition caught move into the day's table, not attached yet, in
-- batches; once none is left the table is attached under a short lock. Expired rows of the
-- default partition go in batches of their own, whatever an attach does.

-- builder_run_facts_attached answers whether the day's table is a partition of run_facts.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_attached(partition text) RETURNS boolean
    LANGUAGE sql STABLE AS $$
    SELECT EXISTS (SELECT FROM pg_inherits WHERE inhparent = 'run_facts'::regclass AND inhrelid = to_regclass(partition))
$$;
-- +goose StatementEnd

-- builder_run_facts_days_due answers the days whose partition is not attached yet: today and
-- days_ahead after it, every retained day whose rows the default partition caught, and every
-- retained day whose table a stopped maintenance left unattached.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_days_due(days_ahead integer, retention_days integer) RETURNS SETOF date
    LANGUAGE sql STABLE AS $$
    SELECT due.day FROM (
        SELECT DISTINCT finished_on AS day FROM run_facts_default
        WHERE finished_on >= (now() AT TIME ZONE 'UTC')::date - retention_days
        UNION
        SELECT (now() AT TIME ZONE 'UTC')::date + offset_days FROM generate_series(0, days_ahead) AS offset_days
        UNION
        SELECT to_date(substring(relname from 11), 'YYYYMMDD') FROM pg_class
        WHERE relname ~ '^run_facts_[0-9]{8}$' AND relkind = 'r' AND NOT relispartition
          AND relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = 'run_facts'::regclass)
    ) AS due
    WHERE due.day >= (now() AT TIME ZONE 'UTC')::date - retention_days
      AND NOT builder_run_facts_attached('run_facts_' || to_char(due.day, 'YYYYMMDD'))
    ORDER BY due.day
$$;
-- +goose StatementEnd

-- builder_run_facts_create_day creates the day's table, not attached, with a constraint that
-- holds its rows to the day, so the attach needs no scan of it.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_create_day(day date) RETURNS text
    LANGUAGE plpgsql AS $$
DECLARE
    partition text := 'run_facts_' || to_char(day, 'YYYYMMDD');
BEGIN
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I (LIKE run_facts INCLUDING ALL, CONSTRAINT %I CHECK (finished_on >= %L AND finished_on < %L))',
        partition, partition || '_day', day, day + 1);
    RETURN partition;
END;
$$;
-- +goose StatementEnd

-- builder_run_facts_drain_day moves at most batch_size of the day's rows from the default
-- partition into the day's table and answers how many it took. Inserts go on meanwhile: the day's
-- table is not attached, so they land in the default partition and a later batch takes them.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_drain_day(day date, batch_size integer) RETURNS integer
    LANGUAGE plpgsql AS $$
DECLARE
    partition text := 'run_facts_' || to_char(day, 'YYYYMMDD');
    taken integer;
BEGIN
    IF builder_run_facts_attached(partition) THEN
        RETURN 0;
    END IF;
    PERFORM builder_run_facts_create_day(day);
    EXECUTE format('WITH batch AS (SELECT ctid FROM run_facts_default WHERE finished_on = %L LIMIT %s), '
        'moved AS (DELETE FROM run_facts_default WHERE ctid IN (SELECT ctid FROM batch) RETURNING *), '
        'inserted AS (INSERT INTO %I SELECT * FROM moved ON CONFLICT DO NOTHING) '
        'SELECT count(*) FROM moved', day, batch_size, partition) INTO taken;
    RETURN taken;
END;
$$;
-- +goose StatementEnd

-- builder_run_facts_attach_day attaches the day's table, drained before, as the day's partition.
-- It locks the parent, then the default partition against writers (an insert's order), moves the
-- few rows that arrived since the last batch, and attaches: the day's constraint spares the scan
-- of the table; the default partition, which holds no row of the day then, is scanned.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_attach_day(day date) RETURNS void
    LANGUAGE plpgsql AS $$
DECLARE
    partition text := 'run_facts_' || to_char(day, 'YYYYMMDD');
BEGIN
    IF builder_run_facts_attached(partition) THEN
        RETURN;
    END IF;
    PERFORM builder_run_facts_create_day(day);
    LOCK TABLE ONLY run_facts IN SHARE UPDATE EXCLUSIVE MODE;
    LOCK TABLE run_facts_default IN EXCLUSIVE MODE;
    EXECUTE format('WITH moved AS (DELETE FROM run_facts_default WHERE finished_on = %L RETURNING *) '
        'INSERT INTO %I SELECT * FROM moved ON CONFLICT DO NOTHING', day, partition);
    EXECUTE format('ALTER TABLE run_facts ATTACH PARTITION %I FOR VALUES FROM (%L) TO (%L)', partition, day, day + 1);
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

-- builder_run_facts_expired answers at most max_drops day tables, attached or left unattached, of
-- days before today minus retention_days, oldest first: a clock that jumped forward costs a few days a run, never the
-- table.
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

-- builder_run_facts_drop drops one expired day's partition by its name, which it checks, in a
-- transaction of its own, apart from the attaching.
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_drop(partition text) RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    IF partition !~ '^run_facts_[0-9]{8}$' THEN
        RAISE EXCEPTION 'not a day partition of run_facts: %', partition;
    END IF;
    -- The parent before the child, as every writer and builder_run_facts_attach_day take them.
    LOCK TABLE ONLY run_facts IN ACCESS EXCLUSIVE MODE;
    EXECUTE format('DROP TABLE IF EXISTS %I', partition);
END;
$$;
-- +goose StatementEnd
