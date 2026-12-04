package service_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// The dispatch of runs to agents (EXECUTION=agent, B83, B84) is driven by a fake agent over a
// real socket.

func onAgents(t *testing.T) *testapplication.Application {
	t.Helper()
	return testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
}

func awaitRun(t *testing.T, application *testapplication.Application, id uuid.UUID, done func(model.Run) bool) model.Run {
	t.Helper()
	var current *model.Run
	require.Eventually(t, func() bool {
		var err error
		current, err = application.Runs.ByID(t.Context(), id)
		require.NoError(t, err)
		return done(*current)
	}, 20*time.Second, 10*time.Millisecond)
	return *current
}

func TestARunGoesToAnAgentWithAFreeSlotWhichFinishesIt(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 1, 0)
	_, commit := project(t, application)

	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, run, assign.Run)
	require.Equal(t, int64(1), assign.Fence)
	require.Equal(t, int64(1), assign.Seq, "the connection's first assignment")
	require.Equal(t, commit, assign.Commit)
	assigned := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateRunning })
	require.Equal(t, keyID, *assigned.AgentID, "assigned to the agent in one guarded move")

	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Run: run, Fence: 2, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Run: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
		Digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000",
	})
	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict, "the report of its own fence, not the other")
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Run: run, Fence: 1, State: "finished"}, settled)
}

// A capacity count that crosses an assignment counts nothing twice: the leader subtracts the
// assignments above the count's seenSeq (B84).
func TestACapacityThatCrossesAnAssignmentFreesNoSlotTwice(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 1, 0)
	_, commit := project(t, application)
	first := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, first, assign.Run)

	second := requestRef(t, application, commit)
	agent.Capacity(2, 1, 0)            // counted before it processed seq 1: still one free in its eyes
	time.Sleep(300 * time.Millisecond) //nolint:forbidigo // nothing happens is what the test shows
	waiting := awaitRun(t, application, second, func(model.Run) bool { return true })
	require.Equal(t, model.RunStateQueued, waiting.State, "the one free slot is seq 1's")

	agent.Capacity(2, 1, 1) // processed seq 1, one slot still free
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, second, assign.Run)
	require.Equal(t, int64(2), assign.Seq)
}

// A run of the agent's session that it does not hold is delivered again in its welcome (B83,
// B86); one it holds is not.
func TestARunningRunIsDeliveredAgainInTheWelcomeOfItsSession(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	first := application.DialAgent(t, testapplication.AgentDial{Key: key})
	first.Hello(hello)
	first.Capacity(2, 1, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	first.Read(protocol.TypeAssign, &assign)

	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := again.Hello(hello) // the same session: the assign was lost with the socket
	require.Len(t, welcome.Assignments, 1)
	require.Equal(t, run, welcome.Assignments[0].Run)
	require.Equal(t, assign.Fence, welcome.Assignments[0].Fence)

	holding := hello
	holding.Holding = []json.RawMessage{json.RawMessage(`{"run":"` + run.String() + `","fence":1}`)}
	third := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Empty(t, third.Hello(holding).Assignments, "a run it holds is not delivered again")
}

// A run cancelled while its agent runs it is settled on the agent (B83, B86).
func TestACancelledRunIsSettledOnItsAgent(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(1, 1, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)

	_, err := application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Run: run, Fence: 1, State: "cancelled"}, settled)
}
