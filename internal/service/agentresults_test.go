package service_test

import (
	"encoding/json"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// assignedRun is a run assigned to a fresh agent, with the agent and its assign.
func assignedRun(t *testing.T) (*testapplication.Application, *testapplication.FakeAgent, protocol.Assign) {
	t.Helper()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 1, 0)
	_, commit := project(t, application)
	requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	return application, agent, assign
}

// A finished that names unit results is taken with the unitResults frame of its assignment that
// came just before it, with that length and SHA-256 (B123).
func TestAFinishedIsTakenWithItsUnitResults(t *testing.T) {
	t.Parallel()
	application, agent, assign := assignedRun(t)
	results, reference, err := protocol.NewUnitResults(assign.Assignment, assign.Fence, json.RawMessage(`{"units":["a"]}`))
	require.NoError(t, err)
	agent.Send(results)
	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
		UnitResults: &reference,
	})
	finished := awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
}

// A finished without its matching unitResults, or unitResults without a finished that names them,
// break the protocol: the leader closes with 1007 and records nothing (B123).
func TestUnitResultsThatDoNotMatchTheirFinishedClose(t *testing.T) {
	t.Parallel()
	for name, send := range map[string]func(agent *testapplication.FakeAgent, assign protocol.Assign){
		"a finished naming results that never came": func(agent *testapplication.FakeAgent, assign protocol.Assign) {
			_, reference, err := protocol.NewUnitResults(assign.Assignment, assign.Fence, json.RawMessage(`{"units":1}`))
			require.NoError(t, err)
			agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, UnitResults: &reference})
		},
		"results the finished does not name": func(agent *testapplication.FakeAgent, assign protocol.Assign) {
			results, _, err := protocol.NewUnitResults(assign.Assignment, assign.Fence, json.RawMessage(`{"units":1}`))
			require.NoError(t, err)
			agent.Send(results)
			agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence})
		},
		"other results than the finished names": func(agent *testapplication.FakeAgent, assign protocol.Assign) {
			results, _, err := protocol.NewUnitResults(assign.Assignment, assign.Fence, json.RawMessage(`{"units":1}`))
			require.NoError(t, err)
			_, other, err := protocol.NewUnitResults(assign.Assignment, assign.Fence, json.RawMessage(`{"units":2}`))
			require.NoError(t, err)
			agent.Send(results)
			agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, UnitResults: &other})
		},
		"a malformed unitResults": func(agent *testapplication.FakeAgent, assign protocol.Assign) {
			agent.SendRaw(`{"type":"unitResults","assignment":"` + assign.Assignment.String() + `","fence":1}`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application, agent, assign := assignedRun(t)
			send(agent, assign)
			require.Equal(t, websocket.CloseInvalidFramePayloadData, agent.AwaitClose())
			run, err := application.Runs.ByID(t.Context(), assign.Assignment)
			require.NoError(t, err)
			require.Equal(t, model.RunStateRunning, run.State, "nothing recorded")
		})
	}
}
