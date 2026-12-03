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
    replayed                boolean NOT NULL, -- answered from the record (B3) instead of executed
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

-- builder_run_facts_maintain creates the partitions of the days from today until days_ahead
-- (UTC), and drops the partitions of the days before today minus retention_days together with the
-- default partition's rows of those days. A day whose rows the default partition caught (the
-- maintenance did not run in time) gets its partition with those rows moved into it. It is
-- idempotent; the server runs it at its start and a housekeeping schedule daily, outside a run's
-- path (the interim exception under the Speed table of the design).
-- +goose StatementBegin
CREATE FUNCTION builder_run_facts_maintain(days_ahead integer, retention_days integer) RETURNS void
    LANGUAGE plpgsql AS $$
DECLARE
    today date := (now() AT TIME ZONE 'UTC')::date;
    day date;
    oldest date := today - retention_days;
    partition record;
BEGIN
    FOR day IN
        SELECT DISTINCT finished_on FROM run_facts_default WHERE finished_on >= oldest
        UNION SELECT today + offset_days FROM generate_series(0, days_ahead) AS offset_days
    LOOP
        IF to_regclass(format('run_facts_%s', to_char(day, 'YYYYMMDD'))) IS NULL THEN
            EXECUTE format('CREATE TABLE %I (LIKE run_facts INCLUDING ALL)', 'run_facts_' || to_char(day, 'YYYYMMDD'));
            EXECUTE format('WITH moved AS (DELETE FROM run_facts_default WHERE finished_on = %L RETURNING *) INSERT INTO %I SELECT * FROM moved',
                day, 'run_facts_' || to_char(day, 'YYYYMMDD'));
            EXECUTE format('ALTER TABLE run_facts ATTACH PARTITION %I FOR VALUES FROM (%L) TO (%L)',
                'run_facts_' || to_char(day, 'YYYYMMDD'), day, day + 1);
        END IF;
    END LOOP;
    FOR partition IN
        SELECT child.relname AS name
        FROM pg_inherits
        JOIN pg_class AS child ON child.oid = pg_inherits.inhrelid
        JOIN pg_class AS parent ON parent.oid = pg_inherits.inhparent
        WHERE parent.relname = 'run_facts' AND child.relname ~ '^run_facts_[0-9]{8}$'
          AND to_date(substring(child.relname from 11), 'YYYYMMDD') < oldest
    LOOP
        EXECUTE format('DROP TABLE %I', partition.name);
    END LOOP;
    DELETE FROM run_facts_default WHERE finished_on < oldest;
END;
$$;
-- +goose StatementEnd
