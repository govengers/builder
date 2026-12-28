package service_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
	"github.com/govengers/builder/pkg/api"
)

// looks are what a test does around the dispatch's reads of the record for work that goes last.
type looks struct{ before, after atomic.Pointer[func()] }

func (l *looks) options(options testapplication.ExecutionOptions) testapplication.ExecutionOptions {
	call := func(hook *atomic.Pointer[func()]) func() {
		return func() {
			if run := hook.Load(); run != nil {
				(*run)()
			}
		}
	}
	options.OnAgents = true
	// the run that comes and goes is one older than it holds anything back: it is not to expire
	options.WaitingDeadline = time.Hour
	options.Dispatched = func(dispatch *service.AgentDispatch) { dispatch.AroundLook(call(&l.before), call(&l.after)) }
	return options
}

// comingBetween has a run that waits for its source arrive between every look and the writes that
// follow it, until ended: a push requested, never made, which the record counts as on its way only
// while it is new.
func (l *looks) comingBetween(t *testing.T, application *testapplication.Application) (ended func()) {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).
		RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	age := func(created string) func() {
		return func() {
			// a failure shows as the test's: the run then holds nothing back, or for good
			ctx, cancel := context.WithTimeout(context.Background(), testapplication.AwaitDeadline)
			defer cancel()
			_, _ = application.Pool.Exec(ctx, "UPDATE runs SET created_at = "+created+" WHERE id = $1", requested.ID)
		}
	}
	old, now := age("now() - interval '11 minutes'"), age("now()")
	old()
	l.before.Store(&old)
	l.after.Store(&now)
	return func() {
		l.after.Store(nil)
		l.before.Store(nil)
		old()
		require.Equal(t, model.RunStateWaiting, awaitRun(t, application, requested.ID, func(model.Run) bool { return true }).State,
			"it was there all along")
	}
}

// Work that arrives between a look and the assignment of a run that goes last is seen by the
// assignment's own transaction: the run stays queued, and starts once a look and its write find
// nothing.
func TestWorkArrivingAfterTheLookRefusesTheRun(t *testing.T) {
	t.Parallel()
	looks := &looks{}
	application := testapplication.NewWithExecution(t, postgres, looks.options(testapplication.ExecutionOptions{}))
	_, commit := project(t, application)
	agent := agentWithSlots(t, application, "agent-1", 1)
	ended := looks.comingBetween(t, application)

	last := requestLast(t, application, "builder", commit)

	requireHeldBack(t, application, last)
	ended()
	agent.assigned(t, last)
}

// unitsOf is a units run of the planning, its two units waiting on the agent that built it, which
// has no slot free.
type unitsOf struct {
	application *testapplication.Application
	agent       *testapplication.FakeAgent
	stored      interface {
		Queued(ctx context.Context, run uuid.UUID, after *model.RunUnit, limit int) ([]model.RunUnit, error)
	}
	run    uuid.UUID
	commit string
	key    string
}

func plannedUnits(t *testing.T, options testapplication.ExecutionOptions, last bool) unitsOf {
	t.Helper()
	proxy := &plannerProxy{}
	options.OnAgents, options.AgentUnits = true, proxy
	application := testapplication.NewWithExecution(t, postgres, options)
	runs, stored, planner := treePlanner(t, application, moduleTree{})
	proxy.UnitPlanner = planner // before any agent dials, so before anything asks
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 0, 0)
	projectID, commit := project(t, application)
	holdsImage(agent, projectID)
	requested, err := application.Client(t, testapplication.AdminKey).
		RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit, Last: &last}, nil)
	require.NoError(t, err)
	run := application.AwaitIntake(t, requested.ID).ID
	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	require.NoError(t, runs.InOneTransaction(t.Context(), "queueRun", func(ctx context.Context) error {
		queued, err := runs.ByID(ctx, run)
		if err != nil {
			return err
		}
		return planner.RunQueued(ctx, *queued)
	}))
	finishBuildWithUnits(t, agent, builds(t, agent))
	setup := unitsOf{application: application, agent: agent, stored: stored, run: run, commit: commit, key: key}
	require.Eventually(t, func() bool { return setup.waiting(t) == 2 }, 20*time.Second, 20*time.Millisecond)
	return setup
}

func (u unitsOf) waiting(t *testing.T) int {
	waiting, err := u.stored.Queued(t.Context(), u.run, nil, 10)
	if err != nil {
		return -1
	}
	return len(waiting)
}

// The same of the units of a run that goes last: the planning's hand-out is refused in its
// transaction, and nothing of it is taken.
func TestWorkArrivingAfterTheLookRefusesTheUnits(t *testing.T) {
	t.Parallel()
	looks := &looks{}
	units := plannedUnits(t, looks.options(testapplication.ExecutionOptions{}), true)
	ended := looks.comingBetween(t, units.application)

	units.agent.Capacity(2, 2, 0)

	testwait.Never(t, func() bool { return units.waiting(t) != 2 }, 3*time.Second, 50*time.Millisecond)
	ended()
	require.Eventually(t, func() bool { return units.waiting(t) == 0 }, testapplication.AwaitDeadline, 50*time.Millisecond)
}

// A free slot no offer holds goes to the waiting units before a queued run that goes last, also in
// the walk of a look (design B123, B174).
func TestAFreeSlotGoesToTheWaitingUnitsBeforeAQueuedRunThatGoesLast(t *testing.T) {
	t.Parallel()
	looks := &looks{}
	var dispatch *service.AgentDispatch
	options := looks.options(testapplication.ExecutionOptions{})
	around := options.Dispatched
	options.Dispatched = func(made *service.AgentDispatch) { dispatch = made; around(made) }
	units := plannedUnits(t, options, false)
	_, otherCommit := seededSecondProject(t, units.application)
	// running for hours, the units run holds nothing back any more
	_, err := units.application.Pool.Exec(t.Context(), "UPDATE runs SET started_at = now() - interval '2 hours' WHERE id = $1", units.run)
	require.NoError(t, err)
	var once atomic.Bool
	free := func() {
		if once.CompareAndSwap(false, true) {
			dispatch.FreeSlots(1) // as after a call of the planning that failed: free and not offered
		}
	}
	looks.after.Store(&free)

	requestLast(t, units.application, "other", otherCommit)

	var assign protocol.Assign
	units.agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, protocol.KindUnit, assign.Kind)
}

// The same of a unit taken again, which keeps its assignment: a lost agent's, asked for once the
// agent is back.
func TestWorkArrivingAfterTheLookRefusesAUnitTakenAgain(t *testing.T) {
	t.Parallel()
	looks := &looks{}
	afterFunc, armed := deadlines()
	units := plannedUnits(t, looks.options(testapplication.ExecutionOptions{AgentAfterFunc: afterFunc}), true)
	units.agent.Capacity(2, 2, 0)
	former := map[uuid.UUID]bool{}
	for range 2 {
		var assign protocol.Assign
		units.agent.Read(protocol.TypeAssign, &assign)
		former[assign.Assignment] = true
	}
	require.NoError(t, units.agent.Connection.Close())
	awaitTimer(t, armed, isGrace).work()
	require.Eventually(t, func() bool { return units.waiting(t) == 2 }, testapplication.AwaitDeadline, 20*time.Millisecond)
	ended := looks.comingBetween(t, units.application)

	again := units.application.DialAgent(t, testapplication.AgentDial{Key: units.key})
	again.Hello(testapplication.NewHello())
	recorded, err := units.application.Runs.ByID(t.Context(), units.run)
	require.NoError(t, err)
	holdsImage(again, recorded.ProjectID)
	again.Capacity(2, 2, 0)

	testwait.Never(t, func() bool { return units.waiting(t) != 2 }, 3*time.Second, 50*time.Millisecond)
	ended()
	for range 2 {
		var assign protocol.Assign
		again.Read(protocol.TypeAssign, &assign)
		require.Contains(t, former, assign.Assignment)
	}
}
