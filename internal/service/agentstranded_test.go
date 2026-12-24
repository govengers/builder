package service_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// An agent from before files moved between parts drops assign.inputs without a word and could report
// a follower green without them: its hello names no capability, and it is given none (B168).
func TestAFollowerGoesOnlyToAnAgentThatTakesItsFiles(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	_, currentKey := application.IssueAgentKey(t, "agent-current")
	_, olderKey := application.IssueAgentKey(t, "agent-older")
	_, commit := splitProject(t, application, buildsAndTests()...)
	current := application.DialAgent(t, testapplication.AgentDial{Key: currentKey})
	current.Hello(testapplication.NewHello())
	current.Capacity(1, 1, 0)
	id := requestRef(t, application, commit)
	var build protocol.Assign
	current.Read(protocol.TypeAssign, &build)
	older := application.DialAgent(t, testapplication.AgentDial{Key: olderKey})
	said := testapplication.NewHello()
	said.Capabilities = nil
	older.Hello(said)
	older.Capacity(2, 2, 0)
	hash := keepFile(t, application, build.Assignment, "sandbox/test")
	_, err := application.Runs.Finish(t.Context(), build.Assignment, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}, model.Stages{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(partsOfRun(t, application, id)) == 3 }, testapplication.AwaitDeadline, 20*time.Millisecond)

	// the agent that takes files is full: the followers wait for it beside the older one's free slots
	current.Capacity(1, 1, 1)
	var follower protocol.Assign
	current.Read(protocol.TypeAssign, &follower)

	require.Equal(t, []model.PartInput{{Name: "build/sandbox/test", SHA256: hash}}, follower.Inputs)
	var other model.Run
	for _, part := range partsOfRun(t, application, id) {
		if part.Part == "service" && part.ID != follower.Assignment {
			other = part
		}
	}
	require.Equal(t, model.RunStateQueued, other.State)

	require.NoError(t, current.Connection.Close())

	endedWith(t, application, other.ID, model.SummaryNoAgentTakesFiles)
}

// The end needs no free slot: an older agent whose slots are all taken is no reason to wait longer.
func TestAStrandedFollowerEndsThoughNoSlotIsFree(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentImageWait: 200 * time.Millisecond})
	_, currentKey := application.IssueAgentKey(t, "agent-current")
	_, olderKey := application.IssueAgentKey(t, "agent-older")
	_, commit := splitProject(t, application, buildsAndTests()...)
	current := application.DialAgent(t, testapplication.AgentDial{Key: currentKey})
	current.Hello(testapplication.NewHello())
	current.Capacity(1, 1, 0)
	id := requestRef(t, application, commit)
	var build protocol.Assign
	current.Read(protocol.TypeAssign, &build)
	older := application.DialAgent(t, testapplication.AgentDial{Key: olderKey})
	said := testapplication.NewHello()
	said.Capabilities = nil
	older.Hello(said)
	older.Capacity(1, 0, 0)
	require.NoError(t, current.Connection.Close())
	keepFile(t, application, build.Assignment, "sandbox/test")
	_, err := application.Runs.Finish(t.Context(), build.Assignment, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}, model.Stages{})
	require.NoError(t, err)

	run := awaitEnd(t, application, id)

	require.Equal(t, model.VerdictErrored, run.Verdict)
	for label, part := range partsOfRun(t, application, id) {
		if part.Part == "service" {
			require.Equal(t, model.SummaryNoAgentTakesFiles, part.Summary, label)
		}
	}
}
