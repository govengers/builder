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
	_, err = pool.Exec(t.Context(), `UPDATE runs SET finished_at = now() - interval '40 days' WHERE id = ANY($1)`, []uuid.UUID{oldest, inUse})
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), `UPDATE runs SET cancelled_at = now() - interval '35 days' WHERE id = $1`, cancelled)
	require.NoError(t, err)

	oldestEnd, err := repositories.Housekeeping.OldestRetainedEnd(t.Context())
	require.NoError(t, err)
	require.WithinDuration(t, time.Now().Add(-40*24*time.Hour), *oldestEnd, time.Minute)
	endedBefore := time.Now().Add(-30 * 24 * time.Hour)
	first, err := repositories.Housekeeping.MarkPruned(t.Context(), endedBefore, 1)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, oldest, first[0].ID, "the oldest end first, one batch at a time")
	rest, err := repositories.Housekeeping.MarkPruned(t.Context(), endedBefore, 10)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{cancelled}, ids(rest), "a cancelled run too; not a run whose commit an open run checks out, not a recent one")
	none, err := repositories.Housekeeping.MarkPruned(t.Context(), endedBefore, 10)
	require.NoError(t, err)
	require.Empty(t, none, "a marked run is never marked again")

	files, err := repositories.Housekeeping.RunFiles(t.Context(), []uuid.UUID{oldest, recent, uuid.New()})
	require.NoError(t, err)
	require.Len(t, files, 2, "an unknown id has no record")
	require.NotNil(t, files[oldest].FilesPrunedAt)
	require.Nil(t, files[recent].FilesPrunedAt)
	run, err := repositories.Runs.ByID(t.Context(), oldest)
	require.NoError(t, err)
	require.Equal(t, files[oldest].FilesPrunedAt, run.FilesPrunedAt)
	require.Equal(t, 2, auditRows(t, pool, "pruneRunFiles"), "every batch that marked has its audit row")
	_, err = pool.Exec(t.Context(), `UPDATE runs SET files_pruned_at = now() WHERE id = $1`, recent)
	require.NoError(t, err, "an ended run may be marked")
}

func TestOnlyAnEndedRunCanHaveItsFilesPruned(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	_, err := repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	queued := runOf(ctx, t, repositories, commitHash, model.RunStateQueued)
	_, err = pool.Exec(t.Context(), `UPDATE runs SET files_pruned_at = now() WHERE id = $1`, queued)
	require.ErrorContains(t, err, "runs_files_pruned_ended")
	oldest, err := repositories.Housekeeping.OldestRetainedEnd(t.Context())
	require.NoError(t, err)
	require.Nil(t, oldest, "no run ended")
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
