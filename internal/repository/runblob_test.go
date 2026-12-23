package repository_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// A run's file is read, as it is written, only for an assignment that still runs as that agent's
// with that fence, of a run that still runs: what the record says ends a read at once, before the
// leader has acted on a cancellation (B144).
func TestAFileIsReadOnlyForARunningAssignment(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	run, assignment := unitAssigned(t, repositories, pool, agent)
	hash := strings.Repeat("a", 64)
	_, err := pool.Exec(t.Context(), "INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, 'out', $2, 7, false, false)", run.ID, hash)
	require.NoError(t, err)
	reader := model.BlobWriter{Assignment: assignment, Agent: agent, Fence: 1}

	size, err := repositories.RunBlobs.Size(t.Context(), run.ID, hash, reader)
	require.NoError(t, err)
	require.Equal(t, int64(7), size)

	for name, other := range map[string]model.BlobWriter{
		"another agent": {Assignment: assignment, Agent: agentKey(t, repositories), Fence: 1},
		"another fence": {Assignment: assignment, Agent: agent, Fence: 2},
	} {
		_, err := repositories.RunBlobs.Size(t.Context(), run.ID, hash, other)
		require.ErrorIs(t, err, model.ErrNotFound, name)
	}
	for _, ended := range []struct{ name, change, back string }{
		{
			"a cancelled run", "UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1",
			"UPDATE runs SET state = 'running', cancelled_at = NULL WHERE id = $1",
		},
		{
			"an assignment given up", "UPDATE assignments SET state = 'given_up', ended_at = now() WHERE run_id = $1",
			"UPDATE assignments SET state = 'assigned', ended_at = NULL WHERE run_id = $1",
		},
	} {
		_, err := pool.Exec(t.Context(), ended.change, run.ID)
		require.NoError(t, err, ended.name)
		_, err = repositories.RunBlobs.Size(t.Context(), run.ID, hash, reader)
		require.ErrorIs(t, err, model.ErrNotFound, ended.name)
		_, err = pool.Exec(t.Context(), ended.back, run.ID)
		require.NoError(t, err, ended.name)
	}
}

// An answer chose its source before the removal over the files' total took the source's files: its
// transaction finds the mark and copies nothing (B144, B74).
func TestAnAnswerNamesNoSourceWhoseFilesWentOverTheTotal(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	system := context.Background()
	source := queuedRun(t, repositories)
	_, err := repositories.Runs.Move(system, source.ID, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
	require.NoError(t, err)
	green, err := repositories.Runs.Move(system, source.ID, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	})
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, 'out', $2, 7, false, false)", green.ID, strings.Repeat("a", 64))
	require.NoError(t, err)
	trim, err := repositories.RunBlobs.RemoveOverTotal(t.Context(), 0)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{green.ID}, trim.Runs)
	require.EqualValues(t, 7, trim.Freed)
	recipe := checkRecipe()
	key := model.AnswerKey{
		Project: source.ProjectID, Tree: commitHash, WorkspaceCommit: commitHash, ImageDigest: imageDigest, ExecutionPolicy: policy,
		Command: recipe.Command, Kind: recipe.Kind, Timeout: recipe.Timeout,
	}

	_, err = repositories.Runs.Answer(system, anotherQueuedRun(t, repositories), key, time.Hour, func(current model.Run) (model.Run, error) {
		return current.Answered(*green, key, time.Now())
	})

	require.ErrorIs(t, err, model.ErrConflict)
}
