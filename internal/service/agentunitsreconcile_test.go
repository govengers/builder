package service_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// finishedGreen is a green report of the assignment.
func finishedGreen(assign protocol.Assign) protocol.Finished {
	exit := 0
	return protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}}
}

// A source that has no unit for the free slots is not asked again for them: they go to the queued
// runs, while the build's run waits for its planning (B123).
func TestSlotsTheSourceLeavesGoToTheQueuedRuns(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 0}
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
	setup.agent.Capacity(2, 2, 0)
	var build protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &build)
	setup.agent.Send(finishedGreen(build))
	setup.agent.Capacity(2, 2, build.Seq)
	next := requestRef(t, setup.application, setup.commit)

	var assign protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &assign)

	require.Equal(t, next, assign.Run)
	asked := func() int {
		plan.mutex.Lock()
		defer plan.mutex.Unlock()
		return plan.nexts
	}
	require.Eventually(t, func() bool {
		before := asked()
		time.Sleep(500 * time.Millisecond)
		return before == asked()
	}, 10*time.Second, 10*time.Millisecond, "nothing happens any more, so the source is not asked again")
}

// A build reported again after a reconnect stays unsettled while its run needs it (B86, B120).
func TestABuildReportedAgainAfterAReconnectIsNotSettled(t *testing.T) {
	t.Parallel()
	hello := testapplication.NewHello()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, hello)
	build, unit := builtWithAUnit(t, setup.agent)
	require.NoError(t, setup.agent.Connection.Close())
	again := setup.application.DialAgent(t, testapplication.AgentDial{Key: setup.key})
	again.Hello(hello)

	again.Send(finishedGreen(build))
	setup.application.Events.AwaitFields(t, map[string]string{"name": "run.agent_finish", "run.id": build.Assignment.String(), "run.finish_repeated": "true"})
	again.Send(finishedGreen(unit))

	var settled protocol.Settled
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, unit.Assignment, settled.Assignment, "the unit's settled is the first: the build's waits")
}

// A cancel ends the run's units on the agent in its own transaction, so it waits for one that is
// being written; the unit is settled before the build (B120, B123).
func TestACancelGivesTheUnitsUpInItsTransaction(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 1}
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	build, unit := builtWithAUnit(t, agent)
	writing, err := application.Pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = writing.Rollback(t.Context()) }()
	_, err = writing.Exec(t.Context(), "SELECT 1 FROM assignments WHERE id = $1 FOR UPDATE", unit.Assignment)
	require.NoError(t, err)

	cancelled := make(chan error, 1)
	client := application.Client(t, testapplication.AdminKey)
	go func() {
		_, err := client.CancelRun(t.Context(), apiclient.CancelRunParameters{ID: setup.run}, nil)
		cancelled <- err
	}()
	select {
	case err := <-cancelled:
		t.Fatalf("cancelled while its unit is being written: %v", err)
	case <-time.After(time.Second):
	}
	require.NoError(t, writing.Rollback(t.Context()))
	require.NoError(t, <-cancelled)

	require.Equal(t, model.AssignmentStateGivenUp, assignmentOf(t, application, unit.Assignment).State)
	decided := plan.decisions()
	require.Len(t, decided, 2, "the unit decided as given up in the cancel")
	var first, second protocol.Settled
	agent.Read(protocol.TypeSettled, &first)
	agent.Read(protocol.TypeSettled, &second)
	require.Equal(t, []uuid.UUID{unit.Assignment, build.Assignment}, []uuid.UUID{first.Assignment, second.Assignment}, "the build is settled last")
}

// movedImage is the agent's stale of an assignment whose image it reads as another.
func movedImage(assign protocol.Assign) protocol.Stale {
	return protocol.Stale{
		Type: protocol.TypeStale, Assignment: assign.Assignment, Fence: assign.Fence,
		Digests: map[string]string{assign.Manifest[0].Reference: "sha256:" + strings.Repeat("b", 64)},
	}
}

// A build whose image moved ran nothing: it is assigned again with the new digest, its kind and
// payload as they were (B83).
func TestABuildWhoseImageMovedIsAssignedAgain(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	setup.agent.Capacity(2, 2, 0)
	var build, again protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &build)

	setup.agent.Send(movedImage(build))
	setup.agent.Read(protocol.TypeAssign, &again)

	require.Equal(t, build.Assignment, again.Assignment)
	require.Equal(t, protocol.KindBuild, again.Kind)
	require.Equal(t, build.Build, again.Build)
	require.Equal(t, build.Fence+1, again.Fence)
	require.Equal(t, "sha256:"+strings.Repeat("b", 64), again.Manifest[0].Digest)
}

// A unit whose image moved after the build cannot run in another: it ends errored (B121).
func TestAUnitWhoseImageMovedIsGivenUp(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	_, unit := builtWithAUnit(t, setup.agent)

	setup.agent.Send(movedImage(unit))

	var settled protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, unit.Assignment, settled.Assignment)
	ended := assignmentOf(t, setup.application, unit.Assignment)
	require.Equal(t, model.AssignmentStateGivenUp, ended.State)
	require.Equal(t, model.Errored("the image moved after the build"), ended.Outcome)
}

// The planning that did not take a lost agent's loss is told again while the agent stays lost (B85).
func TestALostAgentIsToldAgainAfterAFailure(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	plan := &planOf{units: 1, lostFailures: 1}
	agent := unitsRunWith(t, plan, afterFunc, testapplication.NewHello()).agent
	builtWithAUnit(t, agent)

	require.NoError(t, agent.Connection.Close())
	go awaitTimer(t, armed, isGrace).work()

	require.Eventually(t, func() bool {
		plan.mutex.Lock()
		defer plan.mutex.Unlock()
		return len(plan.lost) == 1
	}, 20*time.Second, 20*time.Millisecond)
}

// A planning that misses something a build needs, whatever it answers, leaves the run queued and
// it is tried again: only ErrRunEnded ends it (B120).
func TestAPlanningThatFailsIsTriedAgain(t *testing.T) {
	t.Parallel()
	for name, failure := range decisionErrors {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan := &planOf{units: 1, buildFailures: []error{fmt.Errorf("the layout: %w", failure)}}
			setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
			setup.agent.Capacity(2, 2, 0)

			var build protocol.Assign
			setup.agent.Read(protocol.TypeAssign, &build)

			require.Equal(t, protocol.KindBuild, build.Kind)
		})
	}
}

// A unit whose assignment committed while the source's answer was lost is sent all the same (B83).
func TestAUnitWhoseCommitAnswerWasLostIsSent(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 1, nextFailures: 1}
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())

	_, unit := builtWithAUnit(t, setup.agent)

	require.Equal(t, protocol.KindUnit, unit.Kind)
	require.NotNil(t, unit.Unit)
}

// A cancel that meets the build's end being written is decided on that end: it cancels the run, it
// does not answer a conflict (B120).
func TestACancelThatMeetsTheBuildsEndCancelsTheRun(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application := setup.application
	setup.agent.Capacity(2, 2, 0)
	var build protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &build)
	ending, err := application.Pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = ending.Rollback(t.Context()) }()
	_, err = ending.Exec(t.Context(), "UPDATE assignments SET state = 'finished', verdict = 'green', exit_code = 0, ended_at = now() WHERE id = $1", build.Assignment)
	require.NoError(t, err)

	cancelled := make(chan error, 1)
	client := application.Client(t, testapplication.AdminKey)
	go func() {
		_, err := client.CancelRun(t.Context(), apiclient.CancelRunParameters{ID: setup.run}, nil)
		cancelled <- err
	}()
	time.Sleep(time.Second) // the cancel waits for the row
	require.NoError(t, ending.Commit(t.Context()))

	require.NoError(t, <-cancelled)
	require.Equal(t, model.RunStateCancelled, awaitRun(t, application, setup.run, func(model.Run) bool { return true }).State)
}

// A run whose planning keeps failing holds no slot from the runs behind it, and is tried again.
func TestARunWhosePlanningFailsIsPassedByYoungerRuns(t *testing.T) {
	t.Parallel()
	failures := make([]error, 1000)
	for i := range failures {
		failures[i] = model.ErrNotFound
	}
	plan := &planOf{units: 1, buildFailures: failures}
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
	next := requestRef(t, setup.application, setup.commit)
	setup.agent.Capacity(1, 1, 0)

	var assign protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &assign)

	require.Equal(t, next, assign.Run, "the younger run takes the one slot")
	setup.agent.Capacity(1, 1, assign.Seq)
	require.Eventually(t, func() bool {
		plan.mutex.Lock()
		defer plan.mutex.Unlock()
		return plan.builds >= 3
	}, 20*time.Second, 20*time.Millisecond, "the failing run is tried again")
}
