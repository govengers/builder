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

// A new leader reads from the record that a run moved, and off which agent: it never gives it to
// that one again and never moves it a second time.

// leadMoving starts the server that leads the installation now, whose moved runs wait a minute
// for their agents to come back.
func leadMoving(t *testing.T, led installation) *testapplication.Application {
	t.Helper()
	afterFunc, _ := deadlines()
	return testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: led.url, Events: &testapplication.Events{}, Installation: led.id,
		Execution: testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc, DataDirectory: led.data, AgentImageWait: time.Minute},
	})
}

const takeoverDigest = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"

// movingRun is a run assigned to the first of two agents of former, both holding its image.
func movingRun(t *testing.T, former *testapplication.Application) (first, second *answerAgent, assign protocol.Assign) {
	t.Helper()
	projectID, commit := project(t, former)
	first = connectAnswerAgent(t, former, "agent-1")
	second = connectAnswerAgent(t, former, "agent-2")
	first.report(t, former, projectID, takeoverDigest)
	second.report(t, former, projectID, takeoverDigest)
	second.Capacity(1, 0, 0)
	first.Capacity(1, 1, 0)
	requestRef(t, former, commit)
	first.Read(protocol.TypeAssign, &assign)
	return first, second, assign
}

// reconnect dials the agent's key on another server, holding what it names.
func (a *answerAgent) reconnect(t *testing.T, application *testapplication.Application, project uuid.UUID, holding ...protocol.Assign) {
	t.Helper()
	hello := a.hello
	for _, assign := range holding {
		held, err := json.Marshal(protocol.Held{Assignment: assign.Assignment, Fence: assign.Fence})
		require.NoError(t, err)
		hello.Holding = append(hello.Holding, held)
	}
	a.FakeAgent = application.DialAgent(t, testapplication.AgentDial{Key: a.keyOf})
	a.welcome = a.Hello(hello)
	a.report(t, application, project, takeoverDigest)
}

func TestATakeoverBetweenTheMoveAndTheSecondAgent(t *testing.T) {
	t.Parallel()
	installation := newInstallation(t)
	former := leadMoving(t, installation)
	first, second, assign := movingRun(t, former)
	projectID := assign.Project
	run := assign.Assignment
	first.Send(unprepared(assign, model.PreparationContainer, "no container there"))
	var settled protocol.Settled
	first.Read(protocol.TypeSettled, &settled)
	former.Stop()

	latter := leadMoving(t, installation)
	first.reconnect(t, latter, projectID)
	first.Capacity(1, 1, 0)
	noFrameButTargets(t, first.FakeAgent, 500*time.Millisecond)
	second.reconnect(t, latter, projectID)
	second.Capacity(1, 1, 0)
	var again protocol.Assign
	second.Read(protocol.TypeAssign, &again)
	require.Equal(t, run, again.Assignment)
	require.Greater(t, again.Fence, assign.Fence+1)
	second.Send(unprepared(again, model.PreparationNetwork, "no network here"))
	errored := awaitRun(t, latter, run, ended)
	require.Equal(t, "no network here; first on agent-1: no container there", errored.Summary)
}

func TestATakeoverWhileTheSecondAgentRuns(t *testing.T) {
	t.Parallel()
	installation := newInstallation(t)
	former := leadMoving(t, installation)
	first, second, assign := movingRun(t, former)
	projectID := assign.Project
	run := assign.Assignment
	first.Send(unprepared(assign, model.PreparationContainer, "no container there"))
	second.Capacity(1, 1, 0)
	var again protocol.Assign
	second.Read(protocol.TypeAssign, &again)
	former.Stop()

	latter := leadMoving(t, installation)
	third := connectAnswerAgent(t, latter, "agent-3") // one it could move to, were it to move again
	third.report(t, latter, projectID, takeoverDigest)
	third.Capacity(1, 1, 0)
	second.reconnect(t, latter, projectID, again)
	second.Capacity(1, 0, again.Seq)
	second.Send(unprepared(again, model.PreparationNetwork, "no network here"))
	errored := awaitRun(t, latter, run, ended)
	require.Equal(t, "no network here; first on agent-1: no container there", errored.Summary)
	noFrameButTargets(t, third.FakeAgent, 300*time.Millisecond)
}
