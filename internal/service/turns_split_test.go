package service_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// slotAgent is an agent whose free slots the test says, so no slot is free before the run it
// shall go to waits: an end alone frees none.
type slotAgent struct {
	*testapplication.FakeAgent
	application *testapplication.Application
	slots       int
	seen        int64
}

func connectSlotAgent(t *testing.T, application *testapplication.Application, key string, slots int) *slotAgent {
	t.Helper()
	agent := &slotAgent{FakeAgent: application.DialAgent(t, testapplication.AgentDial{Key: key}), application: application, slots: slots}
	agent.Hello(testapplication.NewHello())
	agent.free(0)
	return agent
}

func (a *slotAgent) free(slots int) { a.Capacity(a.slots, slots, a.seen) }

// take reads the next assignment and says whose part it is: its split run's id and its command's
// last argument, or uuid.Nil for a run that is no part.
func (a *slotAgent) take(t *testing.T) (protocol.Assign, uuid.UUID, string) {
	t.Helper()
	var assign protocol.Assign
	a.Read(protocol.TypeAssign, &assign)
	a.seen = assign.Seq
	run, err := a.application.Runs.ByID(t.Context(), assign.Assignment)
	require.NoError(t, err)
	split := uuid.Nil
	if run.ParentRun != nil {
		split = *run.ParentRun
	}
	return assign, split, assign.Command[len(assign.Command)-1]
}

// end reports the assignment green.
func (a *slotAgent) end(assign protocol.Assign) {
	a.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence})
	a.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Digest: digestOfTests,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(0)},
	})
}

func awaitWaiting(t *testing.T, application *testapplication.Application, runs int) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, waiting := application.Execution.Dispatcher.Counts()
		return waiting == runs
	}, testapplication.AwaitDeadline, 5*time.Millisecond, "%d runs never waited", runs)
}

// The closing part of a split run takes its turn by when its split run was queued: it goes before
// the parts of a run of its project queued meanwhile (B139, B140).
func TestAClosingPartGoesBeforeTheRunsQueuedAfterItsSplitRun(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := connectSlotAgent(t, application, key, 1)
	commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit"})
	first := requestRef(t, application, commit)
	awaitWaiting(t, application, 2)
	requestFresh(t, application, commit)
	awaitWaiting(t, application, 4)
	for range 2 {
		agent.free(1)
		assign, split, _ := agent.take(t)
		require.Equal(t, first, split)
		agent.free(0)
		agent.end(assign)
	}
	awaitWaiting(t, application, 3)

	agent.free(1)
	_, split, part := agent.take(t)

	require.Equal(t, "cover", part)
	require.Equal(t, first, split)
}

// A server started anew reads the same order from the record.
func TestAClosingPartKeepsItsTurnOverARestart(t *testing.T) {
	t.Parallel()
	options := testapplication.LeadingOptions{
		URL: maintained.Database(t), Installation: uuid.New(), Events: &testapplication.Events{},
		Execution: testapplication.ExecutionOptions{OnAgents: true},
	}
	application := testapplication.NewLeading(t, options)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := connectSlotAgent(t, application, key, 1)
	commit := closingProject(t, application, api.RecipePart{Name: "lint"})
	first := requestRef(t, application, commit)
	awaitWaiting(t, application, 1)
	requestFresh(t, application, commit)
	awaitWaiting(t, application, 2)
	agent.free(1)
	assign, _, _ := agent.take(t)
	agent.free(0)
	agent.end(assign)
	awaitWaiting(t, application, 2) // the other run's part and the first one's closing part
	application.Stop()

	application = testapplication.NewLeading(t, options)
	awaitWaiting(t, application, 2)
	agent = connectSlotAgent(t, application, key, 1)
	agent.free(1)
	_, split, part := agent.take(t)

	require.Equal(t, "cover", part)
	require.Equal(t, first, split)
}

// The project that executes fewer runs still goes first (B139), and among one project's runs the
// closing part keeps its turn.
func TestAProjectExecutingFewerRunsGoesBeforeAClosingPart(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := connectSlotAgent(t, application, key, 2)
	commit := closingProject(t, application, api.RecipePart{Name: "lint"})
	_, requestOther := secondProject(t, application)
	first := requestRef(t, application, commit)
	awaitWaiting(t, application, 1)
	second := requestFresh(t, application, commit)
	awaitWaiting(t, application, 2)
	agent.free(2)
	// both at once, their writes in either order
	left, leftSplit, _ := agent.take(t)
	right, rightSplit, _ := agent.take(t)
	require.ElementsMatch(t, []uuid.UUID{first, second}, []uuid.UUID{leftSplit, rightSplit})
	one := left
	if rightSplit == first {
		one = right
	}
	agent.seen = max(left.Seq, right.Seq)
	agent.free(0)
	third := requestFresh(t, application, commit)
	awaitWaiting(t, application, 1)
	other := requestOther()
	awaitWaiting(t, application, 2)
	agent.end(one)
	awaitWaiting(t, application, 3) // the third run's part, the other project's run, the first one's closing

	agent.free(1)
	assign, _, _ := agent.take(t)

	require.Equal(t, other, assign.Assignment, "its project executes no run, the closing part's one")
	agent.free(0)
	agent.end(assign)
	require.Eventually(t, func() bool { executing, _ := application.Execution.Dispatcher.Counts(); return executing == 1 },
		testapplication.AwaitDeadline, 5*time.Millisecond)
	agent.free(1)
	_, split, part := agent.take(t)
	require.Equal(t, "cover", part)
	require.Equal(t, first, split, "not the third run's part %s", third)
}
