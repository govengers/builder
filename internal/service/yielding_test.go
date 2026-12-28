package service_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
	"github.com/govengers/livewire/client"
)

// requestLast requests a run that goes last and answers its id once the server has its commit.
func requestLast(t *testing.T, application *testapplication.Application, project, commit string) uuid.UUID {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).
		RequestRun(t.Context(), api.RequestRunRequest{Project: project, Recipe: "check", Ref: &commit, Last: new(true)}, nil)
	require.NoError(t, err)
	require.True(t, requested.Run.Last)
	return application.AwaitIntake(t, requested.ID).ID
}

func TestARunCannotGoFirstAndLast(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, commit := project(t, application)

	_, err := application.Client(t, testapplication.AdminKey).
		RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit, First: new(true), Last: new(true)}, nil)

	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, map[string]string{"last": "cannot be combined with first"}, refusal.Fields)
}

// A run that goes last waits for a run requested after it, on the agents' dispatch, which is
// offered both from the record (B174).
func TestARunRequestedLaterPassesTheOneThatGoesLast(t *testing.T) {
	t.Parallel()
	queue := agentQueue(t, 1).(*dispatchQueue)
	yielding := requestLast(t, queue.application, projectA, queue.commit)
	require.Eventually(t, func() bool {
		executing, waiting := queue.counts()
		return executing+waiting == 1
	}, 10*time.Second, 5*time.Millisecond)
	later := queue.offer(projectB)

	queue.open()

	require.Equal(t, later, queue.started())
	queue.finish(later)
	require.Equal(t, yielding, queue.started())
}

// agentWithSlots is a fake agent with the slots, which reports both images' digest with what it
// finished.
func agentWithSlots(t *testing.T, application *testapplication.Application, name string, slots int) *answerAgent {
	t.Helper()
	agent := connectAnswerAgent(t, application, name)
	agent.Capacity(slots, slots, 0)
	return agent
}

// finishWhole ends the assignment as the agent does, with the verdict and then its whole log.
func finishWhole(agent *answerAgent, assign protocol.Assign, verdict string, exit int) {
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Digest: digestOfTests,
		Outcome: protocol.Outcome{Verdict: verdict, ExitCode: &exit},
	})
}

// requireHeldBack requires that the run stays queued through more than one look at the record.
func requireHeldBack(t *testing.T, application *testapplication.Application, run uuid.UUID) {
	t.Helper()
	testwait.Never(t, func() bool {
		recorded, err := application.Runs.ByID(t.Context(), run)
		return err != nil || recorded.State != model.RunStateQueued
	}, 3*time.Second, 50*time.Millisecond)
}

// While a split run runs, work that goes last is not given out, whatever places are free: its
// followers are not queued yet, and after a red part whose log is missing it still runs. Once it
// ended, the next look gives the work out (B174).
func TestARunThatGoesLastWaitsWhileASplitRunRuns(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, commit := splitProject(t, application, buildsAndTests()...)
	_, otherCommit := seededSecondProject(t, application)
	agent := agentWithSlots(t, application, "agent-1", 3)
	split := requestRef(t, application, commit)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	agent.Capacity(3, 2, build.Seq)

	yielding := requestLast(t, application, "other", otherCommit)
	requireHeldBack(t, application, yielding)

	finishWhole(agent, build, "red", 1)
	agent.Capacity(3, 3, build.Seq)
	requireHeldBack(t, application, yielding) // the build's log is still to come

	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence})
	agent.assigned(t, yielding)
	awaitRun(t, application, split, func(run model.Run) bool { return run.State == model.RunStateFinished })
}

// An ordinary run that was queued more than an hour ago holds the last work back no longer, and
// still gets a slot that frees up before it (B174).
func TestAnOrdinaryRunQueuedForHoursStillGoesBeforeTheLastWork(t *testing.T) {
	t.Parallel()
	for name, table := range map[string]struct{ slots, maximum int }{
		"one slot frees up":                  {slots: 1},
		"its project may execute no further": {slots: 2, maximum: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := agentQueue(t, table.slots).(*dispatchQueue)
			if table.maximum > 0 {
				queue.limit(projectA, table.maximum)
			}
			queue.open()
			running := queue.offer(projectA)
			require.Equal(t, running, queue.started())
			older := queue.offer(projectA)
			yielding := requestLast(t, queue.application, projectB, queue.otherCommit)
			requireHeldBack(t, queue.application, yielding)

			_, err := queue.application.Pool.Exec(t.Context(), "UPDATE runs SET queued_at = now() - interval '2 hours' WHERE id = $1", older)
			require.NoError(t, err)

			if table.maximum > 0 { // the older run cannot use the free slot: the last one gets it
				require.Equal(t, yielding, queue.started())
				return
			}
			requireHeldBack(t, queue.application, yielding)
			queue.finish(running)
			require.Equal(t, older, queue.started())
			queue.finish(older)
			require.Equal(t, yielding, queue.started())
		})
	}
}

// Every part and repeat row of a run that goes last carries the flag: one without it would hold
// back its own siblings (B174).
func TestEveryPartOfARunThatGoesLastGoesLast(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, commit := splitProject(t, application, buildsAndTests()...)
	agent := agentWithSlots(t, application, "agent-1", 3)
	split := requestLast(t, application, "builder", commit)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	keepFile(t, application, build.Assignment, "sandbox/test")
	finishWhole(agent, build, "green", 0)
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence})
	agent.Capacity(3, 3, build.Seq)

	for range 2 {
		var follower protocol.Assign
		agent.Read(protocol.TypeAssign, &follower)
	}

	parts := partsOfRun(t, application, split)
	require.Len(t, parts, 3)
	for label, part := range parts {
		require.True(t, part.Last, label)
	}
}

// Units of a run that goes last wait while other work is on its way of a project their agent
// takes, although slots are free and nothing else could use them, and the run is not ended for it.
func TestUnitsThatGoLastWaitForWorkOnItsWay(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 2}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentUnits: plan})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(4, 0, 0)
	projectID, commit := project(t, application)
	holdsImage(agent, projectID)
	_, otherCommit := seededSecondProject(t, application)
	run := requestLast(t, application, "builder", commit)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	agent.Capacity(4, 4, 0)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	agent.Capacity(4, 0, build.Seq)
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(0)}})
	var built protocol.Settled
	agent.Read(protocol.TypeSettled, &built)
	limit := 1
	_, err = application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(),
		apiclient.UpdateProjectParameters{Name: "other"}, api.UpdateProjectRequest{MaximumRunning: &limit}, nil)
	require.NoError(t, err)
	requestOther(t, application, otherCommit)
	blocker := requestOther(t, application, otherCommit) // its project runs no further one
	handed := func() int {
		plan.mutex.Lock()
		defer plan.mutex.Unlock()
		return plan.handed
	}

	agent.Capacity(4, 4, build.Seq)

	testwait.Never(t, func() bool {
		recorded, err := application.Runs.ByID(t.Context(), run)
		return err != nil || recorded.State != model.RunStateRunning || handed() > 0
	}, 3*time.Second, 50*time.Millisecond)

	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET queued_at = now() - interval '2 hours' WHERE id = $1", blocker)
	require.NoError(t, err)

	require.Eventually(t, func() bool { return handed() == 2 }, testapplication.AwaitDeadline, 50*time.Millisecond)
}

// An ordinary run that waits for the agent with its image holds back the last work from the free
// agent without it.
func TestARunThatGoesLastTakesNoSlotFromARunWaitingForItsImage(t *testing.T) {
	t.Parallel()
	application := routed(t, time.Minute)
	projectID, commit := project(t, application)
	otherID, otherCommit := seededSecondProject(t, application)
	holder := connectAnswerAgent(t, application, "agent-1")
	holder.holds(t, application, projectID, firstImage)
	holder.Capacity(1, 1, 0)
	running := requestRef(t, application, commit)
	holder.assigned(t, running)
	free := connectAnswerAgent(t, application, "agent-2")
	free.holds(t, application, otherID, secondImage)
	free.Capacity(1, 1, 0)
	waiting := requestRef(t, application, commit)

	yielding := requestLast(t, application, "other", otherCommit)

	requireHeldBack(t, application, yielding)
	requireQueued(t, application, waiting)
}

// A split run's closing part is work on its way like the run's other parts, also where its project
// executes no more than one at once.
func TestARunThatGoesLastWaitsForTheClosingPartOfASplitRun(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	commit := closingProject(t, application, api.RecipePart{Name: "build"})
	_, otherCommit := seededSecondProject(t, application)
	agent := agentWithSlots(t, application, "agent-1", 2)
	_, err := application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(),
		apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{MaximumRunning: new(1)}, nil)
	require.NoError(t, err)
	requestRef(t, application, commit)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	agent.Capacity(2, 1, build.Seq)
	yielding := requestLast(t, application, "other", otherCommit)
	requireHeldBack(t, application, yielding)

	finishWhole(agent, build, "green", 0)
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence})
	agent.Capacity(2, 2, build.Seq)
	var closing protocol.Assign
	agent.Read(protocol.TypeAssign, &closing)
	require.NotEqual(t, yielding, closing.Assignment)
	agent.Capacity(2, 1, closing.Seq)
	requireHeldBack(t, application, yielding)

	finishWhole(agent, closing, "green", 0)
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: closing.Assignment, Fence: closing.Fence})
	agent.Capacity(2, 2, closing.Seq)
	agent.assigned(t, yielding)
}
