-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The stages of an agent's run the server records (design B99): the agent's receipt of its
-- assign and the leader's receipt of its verdict; the assignment's commit is started_at. Nullable
-- columns without a default rewrite nothing, in the facts' partitions neither.
ALTER TABLE runs ADD COLUMN delivered_at timestamptz;
ALTER TABLE runs ADD COLUMN reported_at timestamptz;
ALTER TABLE run_facts ADD COLUMN assign_milliseconds bigint;
ALTER TABLE run_facts ADD COLUMN deliver_milliseconds bigint;
ALTER TABLE run_facts ADD COLUMN report_milliseconds bigint;

-- A day staged before this migration (fact maintenance interrupted between its stage and its
-- attach) has its table detached: ALTER TABLE run_facts reached only the attached partitions.
-- Its table gets the columns too, appended in the same order, so the drain's and the seal's
-- INSERT ... SELECT * and builder_run_facts_staged_rows() match run_facts again.
-- +goose StatementBegin
DO $$
DECLARE
    staged date;
BEGIN
    FOR staged IN SELECT day FROM run_facts_staged ORDER BY day LOOP
        CONTINUE WHEN builder_run_facts_attached('run_facts_' || to_char(staged, 'YYYYMMDD')); -- has them: a partition
        EXECUTE format('ALTER TABLE IF EXISTS %I ADD COLUMN IF NOT EXISTS assign_milliseconds bigint, '
            'ADD COLUMN IF NOT EXISTS deliver_milliseconds bigint, ADD COLUMN IF NOT EXISTS report_milliseconds bigint',
            'run_facts_' || to_char(staged, 'YYYYMMDD'));
    END LOOP;
END;
$$;
-- +goose StatementEnd

-- run_facts_all's SELECT * was expanded when 00012 created it: replaced, it reads the new
-- columns as well. CREATE OR REPLACE keeps the view's grants (a reader role's SELECT).
CREATE OR REPLACE VIEW run_facts_all AS
    SELECT * FROM run_facts
    UNION ALL
    SELECT * FROM builder_run_facts_staged_rows();
