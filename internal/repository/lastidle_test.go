package repository_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
)

// The work on its way that holds back the work that goes last (design B174): a run that does not
// go last and is queued or may still bring work, each for so long, or waits for its source, as one
// whose push is still uploading, for a shorter while.
func TestBlockingProjectsAreThoseWithWorkOnItsWay(t *testing.T) {
	t.Parallel()
	const busy, waiting = time.Hour, 10 * time.Minute
	for name, table := range map[string]struct {
		becomes string
		blocks  bool
	}{
		"queued":                 {"state = 'queued'", true},
		"queued for long":        {"state = 'queued', queued_at = now() - interval '61 minutes'", false},
		"accepted, not queued":   {"state = 'waiting', queued_at = NULL", true},
		"waiting for long":       {"state = 'waiting', queued_at = NULL, created_at = now() - interval '11 minutes'", false},
		"split and running":      {"state = 'running', command = NULL, parts = '[]', started_at = now()", true},
		"units and running":      {"state = 'running', command = NULL, units = '{}', started_at = now()", true},
		"split and long running": {"state = 'running', command = NULL, parts = '[]', started_at = now() - interval '61 minutes'", false},
		"running in one sandbox": {"state = 'running', started_at = now()", false},
		"ended":                  {"state = 'cancelled', cancelled_at = now()", false},
		"queued, and goes last":  {"state = 'queued', last_of_all = true", false},
		"running, and goes last": {"state = 'running', command = NULL, parts = '[]', started_at = now(), last_of_all = true", false},
		"waiting, and goes last": {"state = 'waiting', queued_at = NULL, last_of_all = true", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repositories, pool := testapplication.NewRepositories(t, postgres)
			run := queuedRun(t, repositories)
			_, err := pool.Exec(t.Context(), "UPDATE runs SET "+table.becomes+" WHERE id = $1", run.ID)
			require.NoError(t, err)

			blocking, err := repositories.Runs.BlockingProjects(t.Context(), busy, waiting)

			require.NoError(t, err)
			if table.blocks {
				require.Equal(t, []string{"builder"}, blocking)
			} else {
				require.Empty(t, blocking)
			}
		})
	}
}
