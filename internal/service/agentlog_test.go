package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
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

	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 0, Data: []byte("hello ")})
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence + 1, Offset: 6, Data: []byte("other fence")})
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 12, Data: []byte("later")})
	var resend protocol.Resend
	agent.Read(protocol.TypeResend, &resend)
	require.Equal(t, protocol.Resend{Type: protocol.TypeResend, Assignment: assign.Assignment, Offset: 6}, resend)
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 3, Data: []byte("lo world")}) // overlaps

	require.Eventually(t, func() bool {
		data, err := os.ReadFile(application.Execution.Logs.Path(assign.Assignment))
		return err == nil && string(data) == "hello world"
	}, 5*time.Second, 10*time.Millisecond)
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := again.Hello(hello)
	require.Len(t, welcome.Assignments, 1)
	require.Equal(t, int64(len("hello world")), welcome.Assignments[0].LogBytes)
}

// noEventWait is how long a test looks at the server not doing something that no event tells of:
// real time, long for a goroutine a loaded host delays.
const noEventWait = 3 * time.Second

// A verdict is written only once the copy has the log it reports, and the log completes with the
// agent's logEnd: its followers get their end (B89).
func TestAVerdictWaitsForItsLogAndTheLogEndsWithLogEnd(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	follower, err := application.Execution.Logs.Follow(assign.Assignment)
	require.NoError(t, err)
	defer func() { _ = follower.Close() }()

	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, LogBytes: 4, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
	})
	var resend protocol.Resend
	agent.Read(protocol.TypeResend, &resend)
	require.Equal(t, int64(0), resend.Offset)
	time.Sleep(noEventWait) //nolint:forbidigo // no event says that a verdict waits for its log
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, assign.Assignment, func(model.Run) bool { return true }).State)

	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("done")})
	awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: 4})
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
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("partial")})
	_, err := application.Runs.Cancel(asAdmin(t, application), assign.Assignment)
	require.NoError(t, err)
	follower, err := application.Execution.Logs.Follow(assign.Assignment)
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

// A run the server gives up as lost owes no logEnd: its followers get their end with the run's,
// not logCompletion later (B89).
func TestTheLogOfARunGivenUpAsLostEndsWithoutItsBound(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("partial")})
	follower, err := application.Execution.Logs.Follow(assign.Assignment)
	require.NoError(t, err)
	defer func() { _ = follower.Close() }()

	require.NoError(t, agent.Connection.Close())
	awaitTimer(t, armed, isGrace).work()
	waiting, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		_, complete, err := follower.Wait(waiting, 1<<20) // the bound's timer is never worked
		require.NoError(t, err)
		if complete {
			break
		}
	}
}

// A held outcome's verdict waits for its log like a finished's: the restarted agent is asked for
// the rest, and the verdict is written once the copy has it (B86, B89).
func TestAHeldOutcomeWaitsForItsLog(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("hel")})
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(application.Execution.Logs.Path(assign.Assignment))
		return err == nil && string(data) == "hel"
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, agent.Connection.Close()) // the agent dies mid-stream

	restarted := testapplication.NewHello()
	restarted.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + assign.Assignment.String() + `","fence":1,` +
		`"outcome":{"verdict":"green","exitCode":0,"summary":""},"digest":"","logBytes":11,"stages":{}}`)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(restarted)
	var resend protocol.Resend
	again.Read(protocol.TypeResend, &resend)
	require.Equal(t, int64(3), resend.Offset)
	time.Sleep(noEventWait) //nolint:forbidigo // no event says that a verdict waits for its log
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, assign.Assignment, func(model.Run) bool { return true }).State)

	again.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 3, Data: []byte("lo world")})
	finished := awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
}

// A report of a run that is no running assignment of the agent waits for no log: nothing is asked
// for, and a gap is asked for once while the copy does not move (B89).
func TestNoLogIsAskedForAForeignReportAndAGapIsAskedForOnce(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: uuid.New(), Fence: 1, LogBytes: 10, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 5, Data: []byte("later")})
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 10, Data: []byte("later")})

	var resend protocol.Resend
	agent.Read(protocol.TypeResend, &resend)
	require.Equal(t, protocol.Resend{Type: protocol.TypeResend, Assignment: assign.Assignment, Offset: 0}, resend, "the gap, not the foreign report")
	data, err := agent.Next(noEventWait) // no event says that no frame is still to come
	require.ErrorIs(t, err, testapplication.ErrNoFrame, "no second frame: %s", data)
}

// A run cancelled while the server was paused, found ended at the resume, has its log completed:
// the agent's logEnd closes the copy and the followers get their end (B72, B89).
func TestALogOfARunEndedInAPauseCompletesAfterTheResume(t *testing.T) {
	t.Parallel()
	application, observer, resumes := pausedLeading(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("bytes")})
	follower, err := application.Execution.Logs.Follow(assign.Assignment)
	require.NoError(t, err)
	defer func() { _ = follower.Close() }()

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	_, err = observer.Exec(t.Context(), `UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1`, assign.Assignment)
	require.NoError(t, err)
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: 5})

	waiting, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		size, complete, err := follower.Wait(waiting, 5)
		require.NoError(t, err)
		if complete {
			require.Equal(t, int64(5), size)
			return
		}
	}
}

// The server's stop completes the close handshake with its agents (B86, B89): after its 1001 it
// reads on, so the log frames an agent sends before it answers reach the copy, and only the answer
// ends the connection. The agent here sends its frames after it heard the close, and answers last.
func TestTheServersStopReadsAnAgentsFramesUntilItAnswersTheClose(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	_, commit := project(t, application)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key, WithholdClose: true})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 1, 0)
	requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)

	closing, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- application.AgentSockets.Close(closing) }()
	agent.CloseHeard()

	const frames, size = 8, 32 << 10
	chunk := bytes.Repeat([]byte("x"), size)
	for index := range frames {
		if index == frames/2 { // a ping amid them: the server sends nothing after its close, a pong neither
			require.NoError(t, agent.Connection.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)))
		}
		agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: int64(index * size), Data: chunk})
	}
	select {
	case err := <-closed:
		t.Fatalf("the stop ended before the agent answered its close: %v", err)
	case <-time.After(noEventWait): //nolint:forbidigo // no event says that a stop still waits
	}
	agent.AnswerClose()
	require.NoError(t, <-closed)

	data, err := os.ReadFile(application.Execution.Logs.Path(assign.Assignment))
	require.NoError(t, err)
	require.Len(t, data, frames*size, "every frame before the answer is in the leader's copy")
	application.Events.AwaitFields(t, map[string]string{"agent.disconnect": service.DisconnectShutdown, "agent.close_answered": "true"})
}

// An assignment whose commit's answer was lost is adopted from the record, at a higher fence than
// the one the copy was opened for by an earlier logEnd: the copy follows it, so its log is taken
// once and the run ends green (B86, B89).
func TestTheLogOfAnAssignmentAdoptedAtAHigherFenceIsTaken(t *testing.T) {
	t.Parallel()
	for name, adopt := range map[string]func(t *testing.T, application *testapplication.Application, key string, again protocol.Hello, agent *testapplication.FakeAgent) *testapplication.FakeAgent{
		"by the welcome of a reconnect": func(t *testing.T, application *testapplication.Application, key string, again protocol.Hello, _ *testapplication.FakeAgent) *testapplication.FakeAgent {
			connection := application.DialAgent(t, testapplication.AgentDial{Key: key})
			welcome := connection.Hello(again)
			require.Len(t, welcome.Assignments, 1)
			return connection
		},
		"by a resume": func(t *testing.T, application *testapplication.Application, _ string, _ protocol.Hello, agent *testapplication.FakeAgent) *testapplication.FakeAgent {
			application.Execution.Dispatcher.Pause()
			require.NoError(t, application.Execution.Dispatcher.Resume(t.Context()))
			var assign protocol.Assign
			agent.Read(protocol.TypeAssign, &assign)
			return agent
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := onAgents(t)
			agentKey, key := application.IssueAgentKey(t, "agent-1")
			hello := testapplication.NewHello()
			agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
			agent.Hello(hello)
			_, commit := project(t, application)
			run := requestRef(t, application, commit)
			agent.Capacity(2, 2, 0)
			var assign protocol.Assign
			agent.Read(protocol.TypeAssign, &assign)
			agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: run, Fence: assign.Fence, Bytes: 0})
			// a round trip on the socket: the logEnd was taken
			agent.SendLog(protocol.LogBytes{Assignment: run, Fence: assign.Fence, Offset: 1, Data: []byte("x")})
			var resend protocol.Resend
			agent.Read(protocol.TypeResend, &resend)
			stored, err := application.Runs.ByID(t.Context(), run)
			require.NoError(t, err)
			moved, err := application.Runs.ImageMovedOnAgent(t.Context(), run, agentKey, assign.Fence,
				map[string]string{stored.Image: "sha256:" + strings.Repeat("b", 64)})
			require.NoError(t, err)

			current := adopt(t, application, key, hello, agent)

			current.SendLog(protocol.LogBytes{Assignment: run, Fence: moved.Fence(), Data: []byte("once\n")})
			current.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: moved.Fence(), LogBytes: 5, Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(int)}})
			ended := awaitRun(t, application, run, func(run model.Run) bool { return run.State.Ended() })
			require.Equal(t, model.VerdictGreen, ended.Verdict, ended.Summary)
			content, err := os.ReadFile(application.Execution.Logs.Path(run))
			require.NoError(t, err)
			require.Equal(t, "once\n", string(content))
		})
	}
}

// A server that has less of a held pair's log than its agent asks for the rest at the welcome: of
// a running run from where its file ends, and of an ended one before the `settled` at which the
// agent deletes it, whose bytes it still takes.
func TestAWelcomeAsksForTheLogItLacks(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("hello ")})
	path := application.Execution.Logs.Path(assign.Assignment)
	reads := func(want string) {
		require.Eventually(t, func() bool {
			data, err := os.ReadFile(path) //nolint:gosec // G304: the test's own log
			return err == nil && string(data) == want
		}, 5*time.Second, 10*time.Millisecond)
	}
	reads("hello ")
	hello.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + assign.Assignment.String() + `","fence":1,"digest":"","logBytes":11,"stages":{}}`)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	var resend protocol.Resend
	again.Read(protocol.TypeResend, &resend)
	require.Equal(t, protocol.Resend{Type: protocol.TypeResend, Assignment: assign.Assignment, Offset: 6}, resend)
	again.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 6, Data: []byte("world")})
	reads("hello world")
}

// The former leader is gone with its disk after the verdict: the agent that still holds the pair is
// asked for the whole log, then told `settled` only once all of it is here (B163).
func TestAnEndedRunsLostLogIsAskedForBeforeItIsSettled(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("done")})
	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, LogBytes: 4, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
	})
	awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
	// Followed while the copy is open: a follower that comes after it closed knows of no end.
	follower, err := application.Execution.Logs.Follow(assign.Assignment)
	require.NoError(t, err)
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: 4})
	path := application.Execution.Logs.Path(assign.Assignment)
	waiting, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for complete := false; !complete; {
		_, complete, err = follower.Wait(waiting, 4)
		require.NoError(t, err)
	}
	require.NoError(t, follower.Close())
	require.NoError(t, os.Remove(path))

	hello.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + assign.Assignment.String() + `","fence":1,"digest":"","logBytes":4,"stages":{},"outcome":{"verdict":"green","exitCode":0}}`)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	var resend protocol.Resend
	again.Read(protocol.TypeResend, &resend)
	require.Zero(t, resend.Offset)
	again.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("do")})
	again.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 2, Data: []byte("ne")})
	var settled protocol.Settled
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, assign.Assignment, settled.Assignment)
	data, err := os.ReadFile(path) //nolint:gosec // G304: the test's own log
	require.NoError(t, err)
	require.Equal(t, "done", string(data), "no settled before the last byte")
	again.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: 4})
}
