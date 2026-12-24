package service

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// WithheldAssignment is a dispatcher that knows the running command of the run and holds its
// assignment back while the catch-up does. Its terminal change never reaches the dispatcher's
// Withdraw. The answer are the assignments it sent.
func WithheldAssignment(t *testing.T, run model.Run, caughtUp *CatchUp) func() []int64 {
	t.Helper()
	fixture := newGiven(t)
	fixture.id, fixture.fence, fixture.command = run.ID, 1, true
	assignment := fixture.commandRun(1)
	run.AgentID, run.Assignment = assignment.AgentID, assignment.Assignment
	fixture.dispatch.assignable = caughtUp.Assignable
	caughtUp.wake = fixture.dispatch.Reconsider
	fixture.afterItsWrite(run)
	require.Empty(t, fixture.sent())
	return fixture.sent
}
