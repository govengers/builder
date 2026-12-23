package service_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// failingQueues is a planning whose first failures plannings of a queue fail, as a repository
// that is away makes them; then, when set, runs within each failing one.
type failingQueues struct {
	service.UnitsSource
	failures int32
	calls    atomic.Int32
	then     func(call int32)
}

func (f *failingQueues) RunQueued(context.Context, model.Run) error {
	call := f.calls.Add(1)
	if call > f.failures {
		return nil
	}
	if f.then != nil {
		f.then(call)
	}
	return errors.New("the repository is away")
}

// pushUnitsRun pushes a tree to a new units run, which the planning then judges at its queue.
func pushUnitsRun(t *testing.T, application *testapplication.Application) uuid.UUID {
	t.Helper()
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", requested.ID, unitsDeclaration)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, "the push landed, so it answers taken: %s", output)
	return requested.ID
}

// awaitState waits for the run to reach state and answers it.
func awaitState(t *testing.T, application *testapplication.Application, id uuid.UUID, state model.RunState) *model.Run {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		run, err := application.Runs.ByID(t.Context(), id)
		if assert.NoError(collect, err) {
			assert.Equal(collect, state, run.State)
		}
	}, testapplication.AwaitDeadline, 20*time.Millisecond)
	run, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	return run
}

// A planning that fails for a moment at a run's queue leaves a landed push taken, and the intake
// tries it again until the run is queued (B143).
func TestAFailedPlanningAtTheQueueIsTriedAgain(t *testing.T) {
	t.Parallel()
	planning := &failingQueues{failures: 2}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentUnits: planning})

	run := pushUnitsRun(t, application)

	awaitState(t, application, run, model.RunStateQueued)
	require.Equal(t, int32(3), planning.calls.Load())
}

// A planning that keeps failing at a run's queue for five minutes ends the run errored (B143).
func TestAPlanningThatKeepsFailingAtTheQueueEndsTheRun(t *testing.T) {
	t.Parallel()
	var ahead atomic.Int64
	planning := &failingQueues{failures: 1 << 30, then: func(call int32) {
		if call == 2 {
			ahead.Store(int64(6 * time.Minute))
		}
	}}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, AgentUnits: planning, Now: func() time.Time { return time.Now().Add(time.Duration(ahead.Load())) },
	})

	run := pushUnitsRun(t, application)

	ended := awaitState(t, application, run, model.RunStateFinished)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, model.SummaryPlanningFailed, ended.Summary)
	require.Equal(t, int32(2), planning.calls.Load())
}

// A planning that fails as a starting server takes a landed push is tried again with backoff, not
// only once the push's deadline runs out (B143).
func TestAPlanningThatFailsAtAStartIsTriedAgain(t *testing.T) {
	t.Parallel()
	var failed time.Time
	planning := &failingQueues{failures: 1, then: func(int32) { failed = time.Now() }}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, OnAgents: true, AgentUnits: planning})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", requested.ID, unitsDeclaration)
	require.NoError(t, err)
	// The push landed and nothing took it: the server stopped in between.
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")
	caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), caller.Snapshot()+":"+requested.RefName)
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: scriptedFeed{}})

	runDispatcher(t, dispatcher)

	awaitState(t, application, requested.ID, model.RunStateQueued)
	require.Equal(t, int32(2), planning.calls.Load())
	require.GreaterOrEqual(t, time.Since(failed), time.Second, "not before the planning's own time")
}
