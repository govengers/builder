package repository_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// The work on its way that holds back the work that goes last (design B174): a run that does not
// go last and is queued or may still bring work, each for so long, or waits for its source, as one
// whose push is still uploading, for a shorter while.
func TestBlockingProjectsAreThoseWithWorkOnItsWay(t *testing.T) {
	t.Parallel()
	const busy, units, waiting = time.Hour, 24 * time.Hour, 10 * time.Minute
	for name, table := range map[string]struct {
		becomes string
		blocks  bool
	}{
		"queued":                   {"state = 'queued'", true},
		"queued for long":          {"state = 'queued', queued_at = now() - interval '61 minutes'", false},
		"accepted, not queued":     {"state = 'waiting', queued_at = NULL", true},
		"waiting for long":         {"state = 'waiting', queued_at = NULL, created_at = now() - interval '11 minutes'", false},
		"split and running":        {"state = 'running', command = NULL, parts = '[]', started_at = now()", true},
		"units and running":        {"state = 'running', command = NULL, units = '{}', started_at = now()", true},
		"split and long running":   {"state = 'running', command = NULL, parts = '[]', started_at = now() - interval '61 minutes'", false},
		"units, running for long":  {"state = 'running', command = NULL, units = '{}', started_at = now() - interval '23 hours'", true},
		"units, running for a day": {"state = 'running', command = NULL, units = '{}', started_at = now() - interval '25 hours'", false},
		"units, queued for long":   {"state = 'queued', command = NULL, units = '{}', queued_at = now() - interval '61 minutes'", false},
		"running in one sandbox":   {"state = 'running', started_at = now()", false},
		"ended":                    {"state = 'cancelled', cancelled_at = now()", false},
		"queued, and goes last":    {"state = 'queued', last_of_all = true", false},
		"running, and goes last":   {"state = 'running', command = NULL, parts = '[]', started_at = now(), last_of_all = true", false},
		"waiting, and goes last":   {"state = 'waiting', queued_at = NULL, last_of_all = true", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repositories, pool := testapplication.NewRepositories(t, postgres)
			run := queuedRun(t, repositories)
			_, err := pool.Exec(t.Context(), "UPDATE runs SET "+table.becomes+" WHERE id = $1", run.ID)
			require.NoError(t, err)

			blocking, err := repositories.Runs.BlockingProjects(t.Context(), busy, units, waiting)

			require.NoError(t, err)
			if table.blocks {
				require.Equal(t, []string{"builder"}, blocking)
			} else {
				require.Empty(t, blocking)
			}
		})
	}
}

// An answer that could leave a project out counts as blocked: an agent restricted to that project
// would be given work that goes last (design B174).
func TestMoreProjectsWithWorkOnItsWayThanAreReadBlock(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	run := queuedRun(t, repositories)
	// with the first project and its run, one more than are read at once
	_, err := pool.Exec(t.Context(), `
		WITH more AS (
			INSERT INTO projects
			SELECT (jsonb_populate_record(project, jsonb_build_object('id', gen_random_uuid(), 'name', 'p' || number))).*
			FROM projects AS project, generate_series(1, 10000) AS number
			RETURNING id
		)
		INSERT INTO runs
		SELECT (jsonb_populate_record(run, jsonb_build_object('id', gen_random_uuid(), 'project_id', more.id))).*
		FROM runs AS run, more
		WHERE run.id = $1`, run.ID)
	require.NoError(t, err)

	_, err = repositories.Runs.BlockingProjects(t.Context(), time.Hour, time.Hour, time.Hour)

	require.ErrorIs(t, err, model.ErrBlocked)
}
