package service_test

import (
	"context"
	"io"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// With the server executing (EXECUTION=server) the slot a red part frees goes to another run, not
// to the part's sibling (B139).
func TestTheServerGivesARedPartsSlotToAnotherRun(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Slots: 1})
	started, exits := make(chan uuid.UUID), make(chan int)
	application.Execution.Sandboxes.SetScript(func(ctx context.Context, job model.Job, log io.Writer) model.Termination {
		var code int
		select {
		case started <- job.Run:
		case <-ctx.Done():
		}
		select {
		case code = <-exits:
		case <-ctx.Done():
		}
		return testapplication.Exits("done\n", code)(ctx, job, log)
	})
	nextSplit := func() uuid.UUID {
		select {
		case id := <-started:
			run, err := application.Runs.ByID(t.Context(), id)
			require.NoError(t, err)
			require.NotNil(t, run.ParentRun)
			return *run.ParentRun
		case <-t.Context().Done():
			require.FailNow(t, "no part started")
			return uuid.Nil
		}
	}
	commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit"})
	first := requestRef(t, application, commit)
	require.Equal(t, first, nextSplit())
	second := requestFresh(t, application, commit)
	awaitWaiting(t, application, 3)

	exits <- 1

	require.Equal(t, second, nextSplit())
}
