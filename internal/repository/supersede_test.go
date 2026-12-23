package repository_test

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

// A run queued with a line replaces the older runs of its key, project, recipe and line that
// wait for their push or a slot, and no other: not one that executes, not one of another line,
// recipe or key, not a newer one, and none when it has no line.
func TestAQueuedRunReplacesTheRunsOfItsLineThatHaveNotStarted(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	agent := agentKey(t, repositories)
	lint := checkRecipe()
	lint.Name = "lint"
	_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe(), lint}})
	require.NoError(t, err)
	line, otherLine := strings.Repeat("a", 64), strings.Repeat("b", 64)
	requested := func(line string, recipe model.Recipe) *model.Run {
		run, err := repositories.Runs.Create(ctx, "builder", func(project model.Project) (repository.NewRunParameters, error) {
			return repository.NewRunParameters{
				Recipe: recipe, Image: project.Image, State: model.RunStateWaiting, PushTokenHash: []byte(strings.ReplaceAll(uuid.NewString(), "-", "")), RequestedBy: caller.KeyID, Line: line,
			}, nil
		})
		require.NoError(t, err)
		return run
	}
	queue := func(run *model.Run) *model.Run {
		moved, err := repositories.Runs.Move(ctx, run.ID, "queueRun", func(current model.Run) (model.Run, error) {
			return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash})
		})
		require.NoError(t, err)
		return moved
	}

	running := queue(requested(line, checkRecipe()))
	_, err = repositories.Runs.Move(ctx, running.ID, "assign", func(current model.Run) (model.Run, error) {
		return current.Assigned(model.Take{Agent: agent, Session: uuid.New()})
	})
	require.NoError(t, err)
	queued := queue(requested(line, checkRecipe()))
	waiting := requested(line, checkRecipe())
	kept := []*model.Run{
		running, queue(requested(otherLine, checkRecipe())), queue(requested(line, lint)), queue(requested("", checkRecipe())),
	}

	newer := requested(line, checkRecipe())
	newest := requested(line, checkRecipe())
	require.Equal(t, model.RunStateWaiting, newest.State, "a request alone replaces nothing")
	stored, err := repositories.Runs.ByID(ctx, queued.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, stored.State)

	require.Equal(t, model.RunStateQueued, queue(newer).State)

	for _, run := range []*model.Run{queued, waiting} {
		stored, err := repositories.Runs.ByID(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, model.RunStateCancelled, stored.State)
		require.Equal(t, model.SummarySuperseded(newer.ID), stored.Summary)
		require.NotNil(t, stored.CancelledAt)
	}
	for _, run := range append(kept, newest) {
		stored, err := repositories.Runs.ByID(ctx, run.ID)
		require.NoError(t, err)
		require.NotEqual(t, model.RunStateCancelled, stored.State, "run %s of recipe %s", run.ID, run.Recipe.Name)
	}
}
