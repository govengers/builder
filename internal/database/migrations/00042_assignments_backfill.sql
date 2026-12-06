-- +goose NO TRANSACTION
-- +goose Up
-- The assignments of the runs agents took before 00041 (B83): one per run, its id the run's, from
-- the run's columns. In batches of 1000 runs in id order, each committed on its own, so no lock is
-- held for the history's length (DAT-006); a run that has its assignment already, or a batch
-- taken again, inserts nothing twice. A finished run's assignment reads finished with the run's
-- outcome, also when the leader ended it errored: the run's columns do not tell the two apart.
SET lock_timeout = '5s';
SET statement_timeout = 0;
-- +goose StatementBegin
DO $$
DECLARE
    last  uuid := '00000000-0000-0000-0000-000000000000';
    batch uuid[];
BEGIN
    LOOP
        SELECT array_agg(id ORDER BY id) INTO batch FROM (
            SELECT id FROM runs WHERE id > last AND agent_id IS NOT NULL ORDER BY id LIMIT 1000
        ) AS page;
        EXIT WHEN batch IS NULL;
        INSERT INTO assignments (
            id, run_id, kind, agent_id, agent_session, fence, state, assigned_at, ended_at,
            verdict, exit_code, summary, image_digest, log_bytes, delivered_at, reported_at, agent_stages
        )
        SELECT id, id, 'command', agent_id, agent_session, greatest(assignment_fence, 1),
               CASE state WHEN 'running' THEN 'assigned' WHEN 'finished' THEN 'finished' ELSE 'given_up' END,
               coalesce(started_at, slot_granted_at, created_at),
               CASE state WHEN 'running' THEN NULL ELSE coalesce(finished_at, cancelled_at, clock_timestamp()) END,
               CASE state WHEN 'finished' THEN verdict END, exit_code, coalesce(summary, ''), image_digest,
               log_bytes, delivered_at, reported_at, agent_stages
        FROM runs WHERE id = ANY (batch) AND agent_id IS NOT NULL AND agent_session IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM assignments WHERE assignments.id = runs.id)
        ON CONFLICT (id) DO NOTHING;
        last := batch[array_length(batch, 1)];
        COMMIT;
    END LOOP;
END
$$;
-- +goose StatementEnd
RESET lock_timeout;
RESET statement_timeout;
