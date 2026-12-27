package service_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/pkg/api"
)

// A part whose split run was over before the leadership began ends with it, not as one whose files
// a server took with it.
func TestAPartOfASplitRunThatIsOverIsCancelledWithIt(t *testing.T) {
	t.Parallel()
	kept, parent, parts := splitKept(t, seededClosingProject, api.RecipePart{Name: "lint"})
	ended, err := kept.application.Runs.Abort(t.Context(), parent.ID, "cancelled")
	require.NoError(t, err)
	require.False(t, kept.run(t, parts["lint"].ID).State.Ended(), "the former leader ended before its parts")
	_, err = kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	kept.loseRepository(t)

	require.NoError(t, kept.catchUp(t, nil).Lead(t.Context()))

	part := kept.run(t, parts["lint"].ID)
	require.Equal(t, model.RunStateCancelled, part.State)
	require.Equal(t, model.SummaryParentEnded(*ended), part.Summary)
}
