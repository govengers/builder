package service_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// The leader's copy of an agent's log (B89), driven by a fake agent over a real socket.

// The copy takes frames at its end, asks for a gap, drops another fence's frames, and a welcome
// says where it ends.
func TestTheLogIsCopiedAtItsEndAndAGapIsAskedFor(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)

	agent.SendLog(protocol.LogBytes{Run: assign.Run, Fence: assign.Fence, Offset: 0, Data: []byte("hello ")})
	agent.SendLog(protocol.LogBytes{Run: assign.Run, Fence: assign.Fence + 1, Offset: 6, Data: []byte("other fence")})
	agent.SendLog(protocol.LogBytes{Run: assign.Run, Fence: assign.Fence, Offset: 12, Data: []byte("later")})
	var resend protocol.Resend
	agent.Read(protocol.TypeResend, &resend)
	require.Equal(t, protocol.Resend{Type: protocol.TypeResend, Run: assign.Run, Offset: 6}, resend)
	agent.SendLog(protocol.LogBytes{Run: assign.Run, Fence: assign.Fence, Offset: 3, Data: []byte("lo world")}) // overlaps

	require.Eventually(t, func() bool {
		data, err := os.ReadFile(application.Execution.Logs.Path(assign.Run))
		return err == nil && string(data) == "hello world"
	}, 5*time.Second, 10*time.Millisecond)
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := again.Hello(hello)
	require.Len(t, welcome.Assignments, 1)
	require.Equal(t, int64(len("hello world")), welcome.Assignments[0].LogBytes)
}

// A verdict is written only once the copy has the log it reports, and the log completes with the
// agent's logEnd: its followers get their end (B89).
func TestAVerdictWaitsForItsLogAndTheLogEndsWithLogEnd(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	follower, err := application.Execution.Logs.Follow(assign.Run)
	require.NoError(t, err)
	defer func() { _ = follower.Close() }()

	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Run: assign.Run, Fence: assign.Fence, LogBytes: 4, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
	})
	var resend protocol.Resend
	agent.Read(protocol.TypeResend, &resend)
	require.Equal(t, int64(0), resend.Offset)
	time.Sleep(300 * time.Millisecond) //nolint:forbidigo // nothing is written without the log is what the test shows
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, assign.Run, func(model.Run) bool { return true }).State)

	agent.SendLog(protocol.LogBytes{Run: assign.Run, Fence: assign.Fence, Data: []byte("done")})
	awaitRun(t, application, assign.Run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Run: assign.Run, Fence: assign.Fence, Bytes: 4})
	waiting, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		size, complete, err := follower.Wait(waiting, 4)
		require.NoError(t, err)
		if complete {
			require.Equal(t, int64(4), size)
			break
		}
	}
}

// An ended run's copy closes logCompletion after the end when the agent sends no logEnd (B89).
func TestAnEndedRunsLogClosesWithoutLogEndAfterItsBound(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	agent.SendLog(protocol.LogBytes{Run: assign.Run, Fence: assign.Fence, Data: []byte("partial")})
	_, err := application.Runs.Cancel(asAdmin(t, application), assign.Run)
	require.NoError(t, err)
	follower, err := application.Execution.Logs.Follow(assign.Run)
	require.NoError(t, err)
	defer func() { _ = follower.Close() }()

	awaitTimer(t, armed, func(delay time.Duration) bool { return delay == time.Minute }).work()
	waiting, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		_, complete, err := follower.Wait(waiting, 1<<20)
		require.NoError(t, err)
		if complete {
			break
		}
	}
}
