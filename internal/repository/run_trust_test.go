package repository_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/secret"
	"github.com/govengers/builder/internal/testapplication"
)

// waitingRun creates a project and a run of it that waits for its push, as an admin key.
func waitingRun(t *testing.T, repositories *testapplication.Repositories) uuid.UUID {
	t.Helper()
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	project, err := repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	run, err := repositories.Runs.Create(ctx, project.Name, func(shared model.Project) (repository.NewRunParameters, error) {
		return repository.NewRunParameters{
			Recipe: shared.Recipes[0], Image: shared.Image, State: model.RunStateWaiting, PushTokenHash: secret.Hash("token"), RequestedBy: caller.KeyID,
		}, nil
	})
	require.NoError(t, err)
	return run.ID
}

func queueWithTrust(t *testing.T, runs *repository.RunRepository, id uuid.UUID, trust model.RunTrust) (*model.Run, error) {
	t.Helper()
	return runs.Move(context.Background(), id, "queueRun", func(current model.Run) (model.Run, error) {
		return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash, Trust: trust})
	})
}

func TestARunsTrustIsRecordedWithItsQueuedMoveAndNeverChangedAfter(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	id := waitingRun(t, repositories)
	clean := model.RunTrust{Trust: model.TrustClean, Commit: commitHash, Branch: "main"}

	queued, err := queueWithTrust(t, repositories.Runs, id, clean)

	require.NoError(t, err)
	read, err := repositories.Runs.ByID(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, model.TrustClean, read.Trust)
	require.Equal(t, commitHash, read.TrustCommit)
	require.Equal(t, "main", read.TrustBranch)
	require.Equal(t, read.Trust, queued.Trust)

	started, err := repositories.Runs.Move(context.Background(), id, "startRun", func(current model.Run) (model.Run, error) {
		moved, err := current.Started(startOf(current))
		moved.Trust, moved.TrustCommit, moved.TrustBranch = model.TrustSnapshot, "", ""
		return moved, err
	})

	require.NoError(t, err)
	require.Equal(t, model.TrustClean, started.Trust, "a later move carrying another trust leaves the recorded one")
	require.Equal(t, commitHash, started.TrustCommit)
	require.Equal(t, "main", started.TrustBranch)
}

func TestARunQueuedWithoutATrustCountsAsSnapshot(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	id := waitingRun(t, repositories)

	_, err := queueWithTrust(t, repositories.Runs, id, model.RunTrust{})

	require.NoError(t, err)
	read, err := repositories.Runs.ByID(context.Background(), id)
	require.NoError(t, err)
	require.Empty(t, read.Trust, "none recorded, as for a run queued before trust was")
	require.Equal(t, model.TrustSnapshot, read.TrustOf())
}

func TestTheRecordRefusesATrustThatIsNotOne(t *testing.T) {
	t.Parallel()
	testCases := map[string]model.RunTrust{
		"clean without a commit":                {Trust: model.TrustClean, Branch: "main"},
		"clean with a commit's prefix":          {Trust: model.TrustClean, Commit: commitHash[:12], Branch: "main"},
		"clean without a branch":                {Trust: model.TrustClean, Commit: commitHash},
		"a snapshot with a commit":              {Trust: model.TrustSnapshot, Commit: commitHash},
		"a snapshot with a branch":              {Trust: model.TrustSnapshot, Branch: "main"},
		"another trust":                         {Trust: "trusted"},
		"a commit without a trust":              {Commit: commitHash},
		"a commit and a branch without a trust": {Commit: commitHash, Branch: "main"},
	}
	for name, trust := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repositories, _ := testapplication.NewRepositories(t, postgres)
			id := waitingRun(t, repositories)

			_, err := queueWithTrust(t, repositories.Runs, id, trust)

			require.Error(t, err)
			read, err := repositories.Runs.ByID(context.Background(), id)
			require.NoError(t, err)
			require.Equal(t, model.RunStateWaiting, read.State, "nothing is written")
		})
	}
}
