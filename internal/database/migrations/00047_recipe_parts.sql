-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A recipe runs a command, is cut into units (B119) or is split into named parts (design B135),
-- exactly one of the three: the parts' canonical JSON (model.CanonicalParts), bounded like the
-- units. A run copies it with the recipe (B61); such a split run takes no slot, and each of its
-- parts is a run of its own that names it (B136). The constraints are checked for new rows at
-- once and validated for the existing ones in 00048, which takes no lock that blocks writes.
ALTER TABLE recipes ADD COLUMN parts jsonb;
ALTER TABLE recipes DROP CONSTRAINT recipes_command_or_units;
ALTER TABLE recipes ADD CONSTRAINT recipes_one_work
    CHECK (num_nonnulls(command, units, parts) = 1 AND (units IS NULL OR octet_length(units::text) <= 65536)
        AND (parts IS NULL OR octet_length(parts::text) <= 131072)) NOT VALID;

ALTER TABLE runs ADD COLUMN parts jsonb;
ALTER TABLE runs ADD COLUMN parent_run uuid;
ALTER TABLE runs ADD COLUMN part text;
-- at most 32 shards
-- squawk-ignore prefer-bigint-over-int
ALTER TABLE runs ADD COLUMN shard_index integer;
-- squawk-ignore prefer-bigint-over-int
ALTER TABLE runs ADD COLUMN shard_total integer;
ALTER TABLE runs ADD COLUMN part_merged_at timestamptz;
ALTER TABLE runs DROP CONSTRAINT runs_command_or_units;
ALTER TABLE runs ADD CONSTRAINT runs_one_work
    CHECK (num_nonnulls(command, units, parts) = 1 AND (units IS NULL OR octet_length(units::text) <= 65536)
        AND (parts IS NULL OR octet_length(parts::text) <= 131072)) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_parent_run_fkey FOREIGN KEY (parent_run) REFERENCES runs (id) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_part CHECK (
    (parent_run IS NULL) = (part IS NULL)
    AND (shard_index IS NULL) = (shard_total IS NULL)
    AND (shard_total IS NULL OR (part IS NOT NULL AND shard_total BETWEEN 2 AND 32 AND shard_index BETWEEN 1 AND shard_total))
    AND (part_merged_at IS NULL OR parent_run IS NOT NULL)
) NOT VALID;

-- A part's fact names its split run (B138): the rollups count a split run once, not its parts.
ALTER TABLE run_facts ADD COLUMN parent_run uuid;

-- As 00025 did for the stage columns: a day staged before this migration has its table detached,
-- which gets the column too, so the drain's and the seal's INSERT ... SELECT * and
-- builder_run_facts_staged_rows() match run_facts again, and run_facts_all, whose SELECT * was
-- expanded before, is replaced to read it (its grants stay).
-- +goose StatementBegin
DO $$
DECLARE
    staged date;
BEGIN
    FOR staged IN SELECT day FROM run_facts_staged ORDER BY day LOOP
        CONTINUE WHEN builder_facts_attached('run_facts', 'run_facts_' || to_char(staged, 'YYYYMMDD'));
        EXECUTE format('ALTER TABLE IF EXISTS %I ADD COLUMN IF NOT EXISTS parent_run uuid', 'run_facts_' || to_char(staged, 'YYYYMMDD'));
    END LOOP;
END;
$$;
-- +goose StatementEnd

CREATE OR REPLACE VIEW run_facts_all AS
    SELECT * FROM run_facts
    UNION ALL
    SELECT * FROM builder_run_facts_staged_rows();
