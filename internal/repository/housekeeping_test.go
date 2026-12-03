package repository_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

// runOf creates a run of the project builder of commit, queued, finished or cancelled.
func runOf(ctx context.Context, t *testing.T, repositories *testapplication.Repositories, commit string, state model.RunState) uuid.UUID {
	t.Helper()
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	run, err := repositories.Runs.Create(ctx, "builder", func(shared model.Project) (repository.NewRunParameters, error) {
		return repository.NewRunParameters{Recipe: shared.Recipes[0], Image: shared.Image, State: model.RunStateQueued, Commit: &commit, RequestedBy: caller.KeyID}, nil
	})
	require.NoError(t, err)
	switch state {
	case model.RunStateFinished:
		_, err = repositories.Runs.Move(ctx, run.ID, "finishRun", func(current model.Run) (model.Run, error) {
			return current.Finished(model.Errored("the image is missing"))
		})
	case model.RunStateCancelled:
		_, err = repositories.Runs.Move(ctx, run.ID, "cancelRun", func(current model.Run) (model.Run, error) {
			return current.Aborted("cancelled")
		})
	default:
	}
	require.NoError(t, err)
	return run.ID
}

func TestTheOldestEndedRunsAreMarkedOnceAndOpenRunsKeepTheirCommits(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	_, err := repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	used, free := strings.Repeat("a", 40), strings.Repeat("b", 40)
	oldest := runOf(ctx, t, repositories, free, model.RunStateFinished)
	cancelled := runOf(ctx, t, repositories, free, model.RunStateCancelled)
	inUse := runOf(ctx, t, repositories, used, model.RunStateFinished)
	recent := runOf(ctx, t, repositories, free, model.RunStateFinished)
	runOf(ctx, t, repositories, used, model.RunStateQueued)
	_, err = pool.Exec(t.Context(), `UPDATE run_files SET ended_at = now() - interval '40 days' WHERE run_id = ANY($1)`, []uuid.UUID{oldest, inUse})
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), `UPDATE run_files SET ended_at = now() - interval '35 days' WHERE run_id = $1`, cancelled)
	require.NoError(t, err)

	age, found, err := repositories.Housekeeping.OldestRetainedAge(t.Context())
	require.NoError(t, err)
	require.True(t, found)
	require.InDelta(t, (40 * 24 * time.Hour).Seconds(), age.Seconds(), 60, "the database's clock measures the age")
	retention := 30 * 24 * time.Hour
	first, err := repositories.Housekeeping.MarkPruned(t.Context(), retention, 1, func([]uuid.UUID) {})
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, oldest, first[0].ID, "the oldest end first, one batch at a time")
	rest, err := repositories.Housekeeping.MarkPruned(t.Context(), retention, 10, func([]uuid.UUID) {})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{cancelled}, ids(rest), "a cancelled run too; not a run whose commit an open run checks out, not a recent one")
	none, err := repositories.Housekeeping.MarkPruned(t.Context(), retention, 10, func([]uuid.UUID) {})
	require.NoError(t, err)
	require.Empty(t, none, "a marked run is never marked again")

	files, err := repositories.Housekeeping.RunFiles(t.Context(), []uuid.UUID{oldest, recent, uuid.New()})
	require.NoError(t, err)
	require.Len(t, files, 2, "an unknown id has no record")
	require.NotNil(t, files[oldest].FilesPrunedAt)
	require.Nil(t, files[recent].FilesPrunedAt)
	run, err := repositories.Runs.ByID(t.Context(), oldest)
	require.NoError(t, err)
	require.Equal(t, files[oldest].FilesPrunedAt, run.FilesPrunedAt, "the run shows it")
	require.Equal(t, 2, auditRows(t, pool, "pruneRunFiles"), "every batch that marked has its audit row")
	var parameters string
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT parameters::text FROM livewire_audit WHERE mutation = 'pruneRunFiles' ORDER BY at, id LIMIT 1`).Scan(&parameters))
	require.Contains(t, parameters, `"field": "filesPrunedAt"`)
	require.Contains(t, parameters, `"before": null`, "the changed field, before and after (INT-002)")
	require.Contains(t, parameters, oldest.String())
}

func TestEveryEndOfARunIsRecordedForHousekeeping(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	_, err := repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	queued := runOf(ctx, t, repositories, commitHash, model.RunStateQueued)
	finished := runOf(ctx, t, repositories, commitHash, model.RunStateFinished)
	var ended int
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM run_files WHERE run_id = $1`, queued).Scan(&ended))
	require.Zero(t, ended, "an open run has no end")
	var endedAt, finishedAt time.Time
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT run_files.ended_at, runs.finished_at FROM run_files JOIN runs ON runs.id = run_files.run_id WHERE run_id = $1`, finished).
		Scan(&endedAt, &finishedAt))
	require.Equal(t, finishedAt, endedAt, "the database records the end with the transition")
	var inserted uuid.UUID
	require.NoError(t, pool.QueryRow(t.Context(), `INSERT INTO runs (project_id, recipe, command, timeout_seconds, kind, image, state, verdict, commit_hash, requested_by, finished_at)
		SELECT project_id, recipe, command, timeout_seconds, kind, image, 'finished', 'green', commit_hash, requested_by, now() FROM runs WHERE id = $1 RETURNING id`, finished).Scan(&inserted))
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM run_files WHERE run_id = $1`, inserted).Scan(&ended))
	require.Equal(t, 1, ended, "a run inserted ended has its end recorded too")
	_, found, err := repositories.Housekeeping.OldestRetainedAge(t.Context())
	require.NoError(t, err)
	require.True(t, found)
	existing, err := repositories.Housekeeping.ExistingProjects(t.Context(), []uuid.UUID{uuid.New()})
	require.NoError(t, err)
	require.Empty(t, existing)
}

func TestARequestedPassWaitsOnceInTheQueue(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	first, err := repositories.Housekeeping.RequestPass(t.Context())
	require.NoError(t, err)
	second, err := repositories.Housekeeping.RequestPass(t.Context())
	require.NoError(t, err)
	require.Equal(t, first, second)
	require.Equal(t, 2, auditRows(t, pool, "runHousekeeping"), "every request is audited, as the system")
	_, err = repository.NewHousekeepingRepository(&repository.HousekeepingRepositoryOptions{Pool: pool})
	require.Error(t, err)
}

func ids(runs []model.PrunedRun) []uuid.UUID {
	found := make([]uuid.UUID, 0, len(runs))
	for _, run := range runs {
		found = append(found, run.ID)
	}
	return found
}

func TestTheEndsOfAnOlderHistoryAreBackfilledInBoundedResumableSteps(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	_, err := repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	first := runOf(ctx, t, repositories, commitHash, model.RunStateFinished)
	second := runOf(ctx, t, repositories, commitHash, model.RunStateCancelled)
	runOf(ctx, t, repositories, commitHash, model.RunStateQueued)
	// Runs that ended before run_files and its triggers existed.
	_, err = pool.Exec(t.Context(), `DELETE FROM run_files WHERE run_id = ANY($1)`, []uuid.UUID{first, second})
	require.NoError(t, err)
	missing, err := repositories.Housekeeping.MissingRunFiles(t.Context())
	require.NoError(t, err)
	require.True(t, missing)

	last, recorded, err := repositories.Housekeeping.BackfillRunFiles(t.Context(), uuid.Nil, 1)
	require.NoError(t, err)
	require.Equal(t, first, last, "one bounded step, resumable after the last id it read")
	require.Equal(t, 1, recorded)
	last, recorded, err = repositories.Housekeeping.BackfillRunFiles(t.Context(), last, 1)
	require.NoError(t, err)
	require.Equal(t, second, last)
	require.Equal(t, 1, recorded)
	last, recorded, err = repositories.Housekeeping.BackfillRunFiles(t.Context(), last, 1)
	require.NoError(t, err)
	require.Equal(t, uuid.Nil, last, "none is left")
	require.Zero(t, recorded)
	_, err = pool.Exec(t.Context(), `DELETE FROM run_files WHERE run_id = $1`, second)
	require.NoError(t, err)
	last, recorded, err = repositories.Housekeeping.BackfillRunFiles(t.Context(), uuid.Nil, 1)
	require.NoError(t, err)
	require.Equal(t, second, last, "a pass that starts again from the first run reads only what is missing")
	require.Equal(t, 1, recorded)
	missing, err = repositories.Housekeeping.MissingRunFiles(t.Context())
	require.NoError(t, err)
	require.False(t, missing)
}
