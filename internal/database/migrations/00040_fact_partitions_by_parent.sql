-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The day partitions' maintenance of 00012 and 00028, written for run_facts by name, takes the
-- partitioned table, its parent, so every fact table of B41 (run_facts now, the unit attempts' and
-- the tests' facts of B129 next) is kept by the same functions. Nothing changes for run_facts: the
-- steps, their locks and their order are 00012's; a parent's tables are named as run_facts' are
-- (<parent>_default, <parent>_staged, <parent>_YYYYMMDD, the default partition's CHECK
-- <parent>_default_not_YYYYMMDD), and every one partitions by finished_on and carries run_id. A
-- name is quoted wherever it is formatted (%I), so a parent is only ever a table's name. A day
-- staged before this migration goes on where it stood: its table and its mark are where they were.

-- builder_facts_attached answers whether the day's table is a partition of parent.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_attached(parent text, partition text) RETURNS boolean
    LANGUAGE sql STABLE AS $$
    SELECT EXISTS (SELECT FROM pg_inherits WHERE inhparent = parent::regclass AND inhrelid = to_regclass(partition))
$$;
-- +goose StatementEnd

-- builder_facts_reroute writes a row of a staged day, routed to the default partition of the
-- parent its trigger names (TG_ARGV[0]), into the day's table instead: one lookup of the mark per
-- row the default partition takes, which only a day without its partition sends there.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_reroute() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    parent constant text := TG_ARGV[0];
    staged boolean;
BEGIN
    EXECUTE format('SELECT EXISTS (SELECT FROM %I WHERE day = $1)', parent || '_staged') USING NEW.finished_on INTO staged;
    IF staged THEN
        EXECUTE format('INSERT INTO %I SELECT ($1).* ON CONFLICT DO NOTHING', parent || '_' || to_char(NEW.finished_on, 'YYYYMMDD'))
            USING NEW;
        RETURN NULL;
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

DROP TRIGGER run_facts_default_reroute ON run_facts_default;
CREATE TRIGGER run_facts_default_reroute BEFORE INSERT ON run_facts_default
    FOR EACH ROW EXECUTE FUNCTION builder_facts_reroute('run_facts');

-- builder_facts_staged_rows are the rows of every staged day's table of the parent whose row type
-- parent is (NULL::<parent>), each fact once, as 00012's builder_run_facts_staged_rows read them
-- (see its comment): a staged row whose run the default partition still holds is left out, a
-- day's table counts only while it is no partition and an ordinary table of the schema the caller
-- runs in (its pinned search_path), and every relation is named with that schema; the row type
-- gives only the parent's name. It is no reader's: a parent's own
-- function (builder_run_facts_staged_rows for run_facts) calls it as its owner, with the schema
-- pinned, and that function is what a reader role is granted.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_staged_rows(parent anyelement) RETURNS SETOF anyelement
    LANGUAGE plpgsql STABLE AS $$
DECLARE
    home constant text := current_schema();
    name text;
    staged date;
    partition regclass;
BEGIN
    SELECT class.relname INTO name FROM pg_catalog.pg_type AS type JOIN pg_catalog.pg_class AS class ON class.oid = type.typrelid
    WHERE type.oid = pg_typeof(parent) AND class.relkind = 'p';
    IF name IS NULL THEN
        RAISE EXCEPTION 'not the row of a partitioned table: %', pg_typeof(parent);
    END IF;
    FOR staged IN EXECUTE format('SELECT day FROM %I.%I ORDER BY day', home, name || '_staged') LOOP
        partition := to_regclass(format('%I.%I', home, name || '_' || to_char(staged, 'YYYYMMDD')));
        IF partition IS NOT NULL AND pg_partition_root(partition) IS NULL
           AND EXISTS (SELECT FROM pg_catalog.pg_class WHERE oid = partition AND relkind = 'r' AND relnamespace = quote_ident(home)::regnamespace) THEN
            RETURN QUERY EXECUTE format('SELECT * FROM %I.%I AS staged WHERE NOT EXISTS ('
                'SELECT FROM %I.%I AS caught WHERE caught.finished_on = staged.finished_on AND caught.run_id = staged.run_id)',
                home, name || '_' || to_char(staged, 'YYYYMMDD'), home, name || '_default');
        END IF;
    END LOOP;
END;
$$;
-- +goose StatementEnd
REVOKE EXECUTE ON FUNCTION builder_facts_staged_rows(anyelement) FROM PUBLIC;

-- builder_run_facts_staged_rows keeps its name, its signature and its grants (CREATE OR REPLACE
-- changes neither owner nor privileges): a reader role granted it by docs/deployment.md reads
-- run_facts_all as before. It runs as its owner with the schema pinned, as 00012 set it, and reads
-- through builder_facts_staged_rows.
-- Its body names the schema it is created in, as its search_path does below: the generic function
-- and the row type are found there whatever the search_path names.
-- +goose StatementBegin
DO $do$
BEGIN
    EXECUTE format($create$CREATE OR REPLACE FUNCTION builder_run_facts_staged_rows() RETURNS SETOF %1$I.run_facts
        LANGUAGE plpgsql STABLE SECURITY DEFINER AS $body$
    BEGIN
        RETURN QUERY SELECT * FROM %1$I.builder_facts_staged_rows(NULL::%1$I.run_facts);
    END;
    $body$$create$, current_schema());
END;
$do$;
-- +goose StatementEnd
-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION builder_run_facts_staged_rows() SET search_path = %I, pg_temp', current_schema());
END;
$$;
-- +goose StatementEnd
REVOKE EXECUTE ON FUNCTION builder_run_facts_staged_rows() FROM PUBLIC;

-- builder_facts_days_due answers the days whose partition of parent is not attached yet: today and
-- days_ahead after it, every retained day whose rows the default partition caught, and every
-- retained day that is staged (00028's rule).
-- +goose StatementBegin
CREATE FUNCTION builder_facts_days_due(parent text, days_ahead integer, first_day date) RETURNS SETOF date
    LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN QUERY EXECUTE format('SELECT due.day FROM ('
        'SELECT DISTINCT finished_on AS day FROM %I WHERE finished_on >= $2 '
        'UNION '
        'SELECT (now() AT TIME ZONE ''UTC'')::date + offset_days FROM generate_series(0, $1) AS offset_days '
        'UNION '
        'SELECT day FROM %I'
        ') AS due '
        'WHERE due.day >= $2 AND NOT builder_facts_attached(%L, %L || ''_'' || to_char(due.day, ''YYYYMMDD'')) '
        'ORDER BY due.day', parent || '_default', parent || '_staged', parent, parent)
        USING days_ahead, first_day;
END;
$$;
-- +goose StatementEnd

-- builder_facts_stage_day creates the day's table of parent, not attached, with a CHECK that holds
-- its rows to the day, and marks the day staged; a day already attached is left alone.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_stage_day(parent text, day date) RETURNS void
    LANGUAGE plpgsql AS $$
DECLARE
    partition text := parent || '_' || to_char(day, 'YYYYMMDD');
BEGIN
    IF builder_facts_attached(parent, partition) THEN
        RETURN;
    END IF;
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I (LIKE %I INCLUDING ALL, CONSTRAINT %I CHECK (finished_on >= %L AND finished_on < %L))',
        partition, parent, partition || '_day', day, day + 1);
    EXECUTE format('INSERT INTO %I (day) VALUES ($1) ON CONFLICT DO NOTHING', parent || '_staged') USING day;
END;
$$;
-- +goose StatementEnd

-- builder_facts_staged answers whether the day of parent is staged.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_staged(parent text, day date) RETURNS boolean
    LANGUAGE plpgsql STABLE AS $$
DECLARE
    staged boolean;
BEGIN
    EXECUTE format('SELECT EXISTS (SELECT FROM %I WHERE day = $1)', parent || '_staged') USING day INTO staged;
    RETURN staged;
END;
$$;
-- +goose StatementEnd

-- builder_facts_count_default answers how many rows of the day the default partition of parent
-- holds.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_count_default(parent text, day date) RETURNS integer
    LANGUAGE plpgsql STABLE AS $$
DECLARE
    held integer;
BEGIN
    EXECUTE format('SELECT count(*)::integer FROM %I WHERE finished_on = $1', parent || '_default') USING day INTO held;
    RETURN held;
END;
$$;
-- +goose StatementEnd

-- builder_facts_drain_day moves at most batch_size of a staged day's rows from the default
-- partition of parent into the day's table and answers how many it took.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_drain_day(parent text, day date, batch_size integer) RETURNS integer
    LANGUAGE plpgsql AS $$
DECLARE
    taken integer;
BEGIN
    IF NOT builder_facts_staged(parent, day) THEN
        RETURN 0;
    END IF;
    EXECUTE format('WITH batch AS (SELECT ctid FROM %I WHERE finished_on = %L LIMIT %s), '
        'moved AS (DELETE FROM %I WHERE ctid IN (SELECT ctid FROM batch) RETURNING *), '
        'inserted AS (INSERT INTO %I SELECT * FROM moved ON CONFLICT DO NOTHING) '
        'SELECT count(*) FROM moved', parent || '_default', day, batch_size, parent || '_default', parent || '_' || to_char(day, 'YYYYMMDD'))
        INTO taken;
    RETURN taken;
END;
$$;
-- +goose StatementEnd

-- builder_facts_seal_day answers false while the default partition of parent holds more than
-- seal_rows of the staged day's rows (more batches first); else it moves them and gives the default
-- partition a CHECK that excludes the day, NOT VALID: no scan, a short lock (parent first).
-- +goose StatementBegin
CREATE FUNCTION builder_facts_seal_day(parent text, day date, seal_rows integer) RETURNS boolean
    LANGUAGE plpgsql AS $$
DECLARE
    suffix text := to_char(day, 'YYYYMMDD');
    fallback text := parent || '_default';
    left_over integer;
BEGIN
    IF NOT builder_facts_staged(parent, day) THEN
        RETURN false;
    END IF;
    EXECUTE format('SELECT count(*) FROM (SELECT FROM %I WHERE finished_on = $1 LIMIT $2) AS within_bound', fallback)
        USING day, seal_rows + 1 INTO left_over;
    IF left_over > seal_rows THEN
        RETURN false;
    END IF;
    EXECUTE format('LOCK TABLE ONLY %I IN SHARE UPDATE EXCLUSIVE MODE', parent);
    EXECUTE format('LOCK TABLE %I IN EXCLUSIVE MODE', fallback);
    EXECUTE format('WITH moved AS (DELETE FROM %I WHERE finished_on = %L RETURNING *) '
        'INSERT INTO %I SELECT * FROM moved ON CONFLICT DO NOTHING', fallback, day, parent || '_' || suffix);
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = fallback::regclass AND conname = fallback || '_not_' || suffix) THEN
        EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I CHECK (NOT (finished_on IS NOT NULL AND finished_on >= %L AND finished_on < %L)) NOT VALID',
            fallback, fallback || '_not_' || suffix, day, day + 1);
    END IF;
    RETURN true;
END;
$$;
-- +goose StatementEnd

-- builder_facts_validate_day validates the default partition's CHECK of a sealed day of parent: a
-- scan under SHARE UPDATE EXCLUSIVE, which inserts pass.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_validate_day(parent text, day date) RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE format('ALTER TABLE %I VALIDATE CONSTRAINT %I', parent || '_default', parent || '_default_not_' || to_char(day, 'YYYYMMDD'));
END;
$$;
-- +goose StatementEnd

-- builder_facts_attach_day attaches a sealed and validated day's table to parent: both CHECKs
-- spare ATTACH its scans, so it holds its ACCESS EXCLUSIVE locks only for the catalog change. Then
-- the default partition's CHECK and the mark go; a day not sealed and validated yet is refused.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_attach_day(parent text, day date) RETURNS void
    LANGUAGE plpgsql AS $$
DECLARE
    suffix text := to_char(day, 'YYYYMMDD');
    fallback text := parent || '_default';
BEGIN
    IF builder_facts_attached(parent, parent || '_' || suffix) THEN
        RETURN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = fallback::regclass
                   AND conname = fallback || '_not_' || suffix AND convalidated) THEN
        RAISE EXCEPTION '% day % is not sealed and validated', parent, day;
    END IF;
    EXECUTE format('LOCK TABLE ONLY %I IN SHARE UPDATE EXCLUSIVE MODE', parent);
    EXECUTE format('ALTER TABLE %I ATTACH PARTITION %I FOR VALUES FROM (%L) TO (%L)', parent, parent || '_' || suffix, day, day + 1);
    EXECUTE format('ALTER TABLE %I DROP CONSTRAINT %I', fallback, fallback || '_not_' || suffix);
    EXECUTE format('DELETE FROM %I WHERE day = $1', parent || '_staged') USING day;
END;
$$;
-- +goose StatementEnd

-- builder_facts_delete_expired deletes at most batch_size rows of the default partition of parent
-- before first_day and answers how many.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_delete_expired(parent text, first_day date, batch_size integer) RETURNS integer
    LANGUAGE plpgsql AS $$
DECLARE
    deleted integer;
BEGIN
    EXECUTE format('WITH deleted AS (DELETE FROM %I WHERE ctid IN ('
        'SELECT ctid FROM %I WHERE finished_on < $1 LIMIT $2) RETURNING 1) '
        'SELECT count(*)::integer FROM deleted', parent || '_default', parent || '_default')
        USING first_day, batch_size INTO deleted;
    RETURN deleted;
END;
$$;
-- +goose StatementEnd

-- builder_facts_expired answers at most max_drops day tables of parent, attached or staged, of
-- days before first_day, oldest first: a clock that jumped forward costs a few days a run, never
-- the table.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_expired(parent text, first_day date, max_drops integer) RETURNS SETOF text
    LANGUAGE sql STABLE AS $$
    SELECT child.relname::text
    FROM pg_class AS child
    WHERE left(child.relname, length(parent) + 1) = parent || '_' AND substring(child.relname from length(parent) + 2) ~ '^[0-9]{8}$'
      AND child.relkind = 'r'
      AND child.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = parent::regclass)
      AND to_date(substring(child.relname from length(parent) + 2), 'YYYYMMDD') < first_day
    ORDER BY child.relname
    LIMIT max_drops
$$;
-- +goose StatementEnd

-- builder_facts_drop drops one expired day's table of parent by its name, which it checks, in a
-- transaction of its own, apart from the attaching, with the day's mark and default CHECK if it
-- was staged.
-- +goose StatementBegin
CREATE FUNCTION builder_facts_drop(parent text, partition text) RETURNS void
    LANGUAGE plpgsql AS $$
DECLARE
    suffix text := substring(partition from length(parent) + 2);
BEGIN
    IF left(partition, length(parent) + 1) <> parent || '_' OR suffix !~ '^[0-9]{8}$' THEN
        RAISE EXCEPTION 'not a day partition of %: %', parent, partition;
    END IF;
    -- The parent before the child, as every writer and builder_facts_attach_day take them.
    EXECUTE format('LOCK TABLE ONLY %I IN ACCESS EXCLUSIVE MODE', parent);
    EXECUTE format('ALTER TABLE %I DROP CONSTRAINT IF EXISTS %I', parent || '_default', parent || '_default_not_' || suffix);
    EXECUTE format('DELETE FROM %I WHERE day = $1', parent || '_staged') USING to_date(suffix, 'YYYYMMDD');
    EXECUTE format('DROP TABLE IF EXISTS %I', partition);
END;
$$;
-- +goose StatementEnd

-- The functions written for run_facts by name go: nothing calls them any more.
DROP FUNCTION builder_run_facts_reroute();
DROP FUNCTION builder_run_facts_days_due(integer, date);
DROP FUNCTION builder_run_facts_stage_day(date);
DROP FUNCTION builder_run_facts_drain_day(date, integer);
DROP FUNCTION builder_run_facts_seal_day(date, integer);
DROP FUNCTION builder_run_facts_validate_day(date);
DROP FUNCTION builder_run_facts_attach_day(date);
DROP FUNCTION builder_run_facts_delete_expired(date, integer);
DROP FUNCTION builder_run_facts_expired(date, integer);
DROP FUNCTION builder_run_facts_drop(text);
DROP FUNCTION builder_run_facts_attached(text);
