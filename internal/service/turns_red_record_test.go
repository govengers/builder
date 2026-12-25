package service_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// redSplit is a split run of an idle application whose first part ended red in the record, with
// nobody told.
func redSplit(t *testing.T, application *testapplication.Application) (split, red, waiting uuid.UUID) {
	t.Helper()
	projectID, commit := seededClosingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit"})
	tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, commit)
	require.NoError(t, err)
	split = requestRef(t, application, commit)
	var parts []uuid.UUID
	require.Eventually(t, func() bool {
		rows, err := application.Pool.Query(t.Context(), "SELECT id FROM runs WHERE parent_run = $1 ORDER BY id", split)
		if err != nil {
			return false
		}
		defer rows.Close()
		parts = nil
		for rows.Next() {
			var part uuid.UUID
			if rows.Scan(&part) != nil {
				return false
			}
			parts = append(parts, part)
		}
		return rows.Err() == nil && len(parts) == 2
	}, testapplication.AwaitDeadline, 10*time.Millisecond)
	_, err = application.Runs.Start(asAdmin(t, application), parts[0], model.Start{
		ImageDigest: testapplication.DigestOf(sandboxImage), Tree: tree, WorkspaceCommit: commit, ExecutionPolicy: application.Execution.Policy,
	}, model.Stages{})
	require.NoError(t, err)
	_, err = application.Runs.Finish(t.Context(), parts[0], model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "red"}, model.Stages{})
	require.NoError(t, err)
	return split, parts[0], parts[1]
}

// What the record says of a red part reaches the slots with every read of its split run's parts
// (B139): of a waiting one before its offer, whatever its answer lookup does, and of the red one
// itself, should the server never have had the answer to its own write.
func TestEveryReadOfARedSplitRunTellsTheSlots(t *testing.T) {
	t.Parallel()
	for name, delivered := range map[string]bool{"a waiting part at a resynchronisation": false, "the red part from the feed too": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
			split, red, _ := redSplit(t, application)
			feed := scriptedFeed{}
			if delivered {
				changes := make(chan livewire.Change, 1)
				changes <- changed(red)
				feed.changes = changes
			}
			agents := &fakeAgents{red: make(chan uuid.UUID, 2)}
			dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: feed, agents: agents})
			runDispatcher(t, dispatcher)

			require.Equal(t, split, testapplication.Receive(t, agents.red, testapplication.AwaitDeadline, "told"))
			if delivered { // the waiting part's read told it, the red one's does again
				require.Equal(t, split, testapplication.Receive(t, agents.red, testapplication.AwaitDeadline, "told by the red part"))
			}
		})
	}
}

// The age of a red end is counted when the run is read, so what waits between its read and its
// turn counts towards the bound (B139).
func TestAReadRunsRedEndKeepsAgeing(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, red, waiting := redSplit(t, application)
	ended, err := application.Runs.ByID(t.Context(), red)
	require.NoError(t, err)
	time.Sleep(time.Second) //nolint:forbidigo // the record's times have to differ

	part, err := application.Runs.ByID(t.Context(), waiting)

	require.NoError(t, err)
	require.False(t, part.SplitRedAt.IsZero())
	age := time.Since(part.SplitRedAt)
	require.GreaterOrEqual(t, age, time.Second, "the age at its read")
	require.Less(t, age, time.Since(*ended.FinishedAt)+time.Second)
}

// A split run that ended has no red part to tell of: a cancelled sibling's change after it makes no
// entry anew (B139).
func TestAnEndedSplitRunsPartsSayNothingOfARedPart(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	split, _, waiting := redSplit(t, application)
	_, err := application.Runs.Cancel(asAdmin(t, application), split)
	require.NoError(t, err)

	part, err := application.Runs.ByID(t.Context(), waiting)

	require.NoError(t, err)
	require.True(t, part.SplitRedAt.IsZero())
}
