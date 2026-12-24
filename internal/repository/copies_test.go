package repository_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// The comparison of a new leader reads every file the record names, in pages where they are many (B166):
// the builds' binaries of ended runs are not among them, and a pruned run keeps no log.
func TestTheNamedFilesAreReadInPages(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	const many = 10_000
	source := runs.add(t, 1, time.Hour)[0]
	_, err := runs.pool.Exec(t.Context(),
		"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) SELECT $1, 'file' || n, lpad(to_hex(n), 64, '0'), 1, false, false FROM generate_series(1, $2::int) AS n",
		source, many)
	require.NoError(t, err)
	_, err = runs.pool.Exec(t.Context(),
		"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, 'built', $2, 1, true, true)", source, strings.Repeat("b", 64))
	require.NoError(t, err)

	connection, err := pgx.ConnectConfig(t.Context(), runs.pool.Config().ConnConfig.Copy())
	require.NoError(t, err)
	defer func() { require.NoError(t, connection.Close(t.Context())) }()
	files := repository.NewCopiesRepository()
	began := time.Now()
	var after repository.WantedFile
	count := 0
	for {
		page, err := files.WantedFiles(t.Context(), connection, after)
		require.NoError(t, err)
		if len(page) == 0 {
			break
		}
		for _, file := range page {
			require.NotEqual(t, "built", file.Name)
		}
		count, after = count+len(page), page[len(page)-1]
	}
	t.Logf("%d named files read in %s", count, time.Since(began))
	require.Equal(t, many+1, count, "the files of the run made here and its own")

	unknown := uuid.Must(uuid.NewV7())
	kept, err := files.KeptLogs(t.Context(), connection, []uuid.UUID{source, unknown})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{source}, kept)
	_, err = runs.pool.Exec(t.Context(), "UPDATE run_files SET pruned_at = now() WHERE run_id = $1", source)
	require.NoError(t, err)
	kept, err = files.KeptLogs(t.Context(), connection, []uuid.UUID{source})
	require.NoError(t, err)
	require.Empty(t, kept)

	run := runs.green
	there, err := files.Projects(t.Context(), connection, []uuid.UUID{run.ProjectID, unknown})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{run.ProjectID}, there)
	named, err := files.NamedBlobs(t.Context(), connection, run.ProjectID, []string{strings.Repeat("b", 64), strings.Repeat("0", 64)})
	require.NoError(t, err)
	require.Equal(t, []string{strings.Repeat("b", 64)}, named)
}

// How the logs stand is read for the standbys (B166): a run's own with its run, a units run's only
// once its log is owed nothing, an execution's under its fence; a command's is its run's.
func TestHowTheLogsStandIsRead(t *testing.T) {
	t.Parallel()
	ended := newEndedRuns(t)
	finished, owing := ended.green.ID, ended.add(t, 1, time.Hour)[0]
	agent := agentKey(t, ended.repositories)
	running := assigned(t, ended.repositories, agent, uuid.New())
	held, over := uuid.New(), uuid.New()
	_, err := ended.pool.Exec(t.Context(), `
		INSERT INTO assignments (id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at, ended_at, verdict, log_bytes)
		VALUES ($1, $3, 'unit', 'example.com/held', 1, $4, gen_random_uuid(), 3, 'assigned', now(), NULL, NULL, NULL),
			($2, $3, 'unit', 'example.com/over', 1, $4, gen_random_uuid(), 1, 'finished', now(), now(), 'green', 7)`,
		held, over, running.ID, agent)
	require.NoError(t, err)
	_, err = ended.pool.Exec(t.Context(), "UPDATE runs SET log_bytes = 5 WHERE id = $1", finished)
	require.NoError(t, err)
	_, err = ended.pool.Exec(t.Context(), "INSERT INTO run_unit_logs (run_id) VALUES ($1)", owing)
	require.NoError(t, err)

	connection, err := pgx.ConnectConfig(t.Context(), ended.pool.Config().ConnConfig.Copy())
	require.NoError(t, err)
	defer func() { require.NoError(t, connection.Close(t.Context())) }()
	files := repository.NewCopiesRepository()
	ids := []uuid.UUID{finished, owing, running.ID, held, over, uuid.New()}
	ends, err := files.LogEnds(t.Context(), connection, ids)

	require.NoError(t, err)
	require.ElementsMatch(t, []model.LogEnd{
		{ID: finished, Generation: 1, Over: true, Length: new(int64(5))},
		{ID: owing, Generation: 1},
		{ID: running.ID, Generation: 1},
		{ID: held, Generation: 3},
		{ID: over, Generation: 1, Over: true, Length: new(int64(7))},
	}, ends)

	_, err = ended.pool.Exec(t.Context(), "UPDATE run_unit_logs SET settled = true WHERE run_id = $1", owing)
	require.NoError(t, err)
	ends, err = files.LogEnds(t.Context(), connection, []uuid.UUID{owing})
	require.NoError(t, err)
	require.Equal(t, []model.LogEnd{{ID: owing, Generation: 1, Over: true}}, ends)
}

// What a leader looks at each second (B166), the logs that just ended, is read through the indexes
// of the ends, however many ended before.
func TestTheLogsThatJustEndedAreReadThroughIndexes(t *testing.T) {
	t.Parallel()
	ended := newEndedRuns(t)
	const many = 10_000
	old := ended.add(t, many, 24*time.Hour)
	_, err := ended.pool.Exec(t.Context(), "UPDATE runs SET finished_at = now() - interval '1 day' WHERE id = ANY($1)", old)
	require.NoError(t, err)
	// a units run the server still owes something: ended, not over
	owing := ended.add(t, 1, time.Hour)[0]
	_, err = ended.pool.Exec(t.Context(), "INSERT INTO run_unit_logs (run_id) VALUES ($1)", owing)
	require.NoError(t, err)
	_, err = ended.pool.Exec(t.Context(), "UPDATE runs SET log_bytes = 5 WHERE id = $1", ended.green.ID)
	require.NoError(t, err)
	agent := agentKey(t, ended.repositories)
	just := uuid.New()
	_, err = ended.pool.Exec(t.Context(), `
		INSERT INTO assignments (id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at, ended_at, verdict, log_bytes)
		SELECT gen_random_uuid(), $1, 'unit', 'example.com/unit/' || g, 1, $2, gen_random_uuid(), 1, 'finished',
			now() - interval '2 days', now() - interval '1 day', 'green', 1
		FROM generate_series(1, $3) AS g`, ended.green.ID, agent, many)
	require.NoError(t, err)
	_, err = ended.pool.Exec(t.Context(), `
		INSERT INTO assignments (id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at, ended_at, verdict, log_bytes)
		VALUES ($1, $2, 'unit', 'example.com/just', 1, $3, gen_random_uuid(), 2, 'finished', now(), now(), 'green', 9)`, just, ended.green.ID, agent)
	require.NoError(t, err)
	_, err = ended.pool.Exec(t.Context(), "ANALYZE runs, assignments, run_unit_logs")
	require.NoError(t, err)

	plan := explain(t, ended.pool, `EXPLAIN SELECT runs.id, 1::bigint,
			(runs.state IN ('finished', 'cancelled')
				AND NOT EXISTS (SELECT 1 FROM run_unit_logs WHERE run_unit_logs.run_id = runs.id AND NOT run_unit_logs.settled))::boolean,
			runs.log_bytes FROM runs
		WHERE coalesce(runs.finished_at, runs.cancelled_at) >= now() - make_interval(secs => $1::float8)
		UNION ALL
		SELECT id, fence, true, log_bytes FROM assignments
		WHERE state <> 'assigned' AND kind <> 'command' AND ended_at >= now() - make_interval(secs => $1::float8)`, 600.0)
	t.Log(plan)
	require.Contains(t, plan, "runs_ended_at")
	require.Contains(t, plan, "assignments_ended")
	require.NotContains(t, plan, "Seq Scan on runs", plan)
	require.NotContains(t, plan, "Seq Scan on assignments", plan)

	connection, err := pgx.ConnectConfig(t.Context(), ended.pool.Config().ConnConfig.Copy())
	require.NoError(t, err)
	defer func() { require.NoError(t, connection.Close(t.Context())) }()
	began := time.Now()
	files := repository.NewCopiesRepository()
	found, err := files.LogsOverSince(t.Context(), connection, 10*time.Minute)
	require.NoError(t, err)
	t.Logf("%d logs that just ended read in %s", len(found), time.Since(began))
	require.ElementsMatch(t, []model.LogEnd{
		{ID: ended.green.ID, Generation: 1, Over: true, Length: new(int64(5))},
		{ID: just, Generation: 2, Over: true, Length: new(int64(9))},
		{ID: owing, Generation: 1},
	}, found)
}
