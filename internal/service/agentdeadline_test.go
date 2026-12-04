package service_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// The deadlines and the hello's decisions of the agents' runs (B82, B85, B86), driven by a fake
// agent over a real socket; the deadlines' timers are the test's.

// armedTimer is a deadline the dispatch armed: its delay and its work.
type armedTimer struct {
	delay time.Duration
	work  func()
}

// deadlines is an AfterFunc that hands every armed deadline to the test.
func deadlines() (func(time.Duration, func()) func() bool, chan armedTimer) {
	armed := make(chan armedTimer, 64)
	return func(delay time.Duration, work func()) func() bool {
		armed <- armedTimer{delay: delay, work: work}
		return func() bool { return true }
	}, armed
}

// awaitTimer waits for an armed deadline that matches.
func awaitTimer(t *testing.T, armed chan armedTimer, matches func(time.Duration) bool) armedTimer {
	t.Helper()
	for {
		select {
		case timer := <-armed:
			if matches(timer.delay) {
				return timer
			}
		case <-time.After(10 * time.Second):
			t.Fatal("no such deadline was armed")
		}
	}
}

func isGrace(delay time.Duration) bool { return delay == testapplication.AgentGrace }

// isBackstop is the backstop of a run of the test project's recipe (600 s): 15 min + 600 s + 5 min
// after its start.
func isBackstop(delay time.Duration) bool { return delay > 25*time.Minute && delay <= 30*time.Minute }

// assigned is an agent with a run assigned on its first connection.
func assigned(t *testing.T, application *testapplication.Application, key string, hello protocol.Hello) (*testapplication.FakeAgent, protocol.Assign) {
	t.Helper()
	_, commit := project(t, application) // before the dial: the fake agent answers pings only while it reads
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(2, 1, 0)
	requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	return agent, assign
}

func endedWith(t *testing.T, application *testapplication.Application, run uuid.UUID, summary string) {
	t.Helper()
	ended := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, summary, ended.Summary)
}

// The grace armed at the end of an agent's connection gives its runs away; a hello before it
// keeps them (B85).
func TestTheGraceGivesTheRunsOfAnAgentThatDidNotComeBackAway(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc})
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)

	require.NoError(t, agent.Connection.Close())
	early := awaitTimer(t, armed, isGrace)
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	early.work() // the agent came back: nothing is given away
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, assign.Run, func(model.Run) bool { return true }).State)

	require.NoError(t, again.Connection.Close())
	awaitTimer(t, armed, isGrace).work()
	endedWith(t, application, assign.Run, model.SummaryLostAgent)
}

// A run still running at its backstop is errored "the agent did not report", and its agent gets
// settled (B85).
func TestTheBackstopEndsARunItsAgentNeverReported(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())

	awaitTimer(t, armed, isBackstop).work()
	endedWith(t, application, assign.Run, model.SummaryAgentDidNotReport)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, assign.Run, settled.Run)
}

// At a hello: an abandoned run is errored "lost the agent" and not delivered again (B85); a
// restarted agent's held outcome of its earlier session is recorded, and a run of that session it
// does not hold is errored "the agent restarted" (B86).
func TestAHelloDecidesAboutAbandonedHeldAndForeignSessionRuns(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(3, 3, 0)
	_, commit := project(t, application)
	runs := []uuid.UUID{requestRef(t, application, commit), requestRef(t, application, commit), requestRef(t, application, commit)}
	fences := map[uuid.UUID]int64{}
	for range runs {
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		fences[assign.Run] = assign.Fence
	}
	abandoned, held, lost := runs[0], runs[1], runs[2]

	sameSession := hello
	sameSession.Abandoned = []protocol.RunFence{{Run: abandoned, Fence: fences[abandoned]}}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := again.Hello(sameSession)
	for _, delivered := range welcome.Assignments {
		require.NotEqual(t, abandoned, delivered.Run, "an abandoned run is not delivered again")
	}
	endedWith(t, application, abandoned, model.SummaryLostAgent)

	restarted := testapplication.NewHello() // a new session
	restarted.Holding = []json.RawMessage{json.RawMessage(`{"run":"` + held.String() + `","fence":1,` +
		`"outcome":{"verdict":"green","exitCode":0,"summary":""},"digest":"","logBytes":0,"stages":{}}`)}
	third := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Empty(t, third.Hello(restarted).Assignments)
	recorded := awaitRun(t, application, held, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, recorded.Verdict, "the held outcome of the earlier session")
	endedWith(t, application, lost, model.SummaryAgentRestarted)
}

// A held run the record does not know is told to stop and reported (B86).
func TestAHeldRunTheRecordDoesNotKnowIsSettledAndReported(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	unknown := uuid.New()
	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{json.RawMessage(`{"run":"` + unknown.String() + `","fence":3}`)}
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)

	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, unknown, settled.Run)
	application.Events.AwaitFields(t, map[string]string{"name": "agent.unknown_run", "run.id": unknown.String()})
}

// A revoked agent's runs end at once, without the grace, also when it has no connection (B82).
func TestARevokedAgentsRunsEndAtOnce(t *testing.T) {
	t.Parallel()
	afterFunc, _ := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	require.NoError(t, agent.Connection.Close())
	require.Eventually(t, func() bool { return !application.Agents.Current(keyID, 1) }, 5*time.Second, 10*time.Millisecond)

	_, err := application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: keyID}, nil)
	require.NoError(t, err)
	endedWith(t, application, assign.Run, model.SummaryAgentRevoked)
}

// A resume arms the grace of an agent without a connection again from the leader's acquisition
// (B85).
func TestAResumeArmsTheGraceOfAnAgentWithoutAConnection(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	afterFunc, armed := deadlines()
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait,
		Execution: testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	require.NoError(t, agent.Connection.Close())
	awaitTimer(t, armed, isGrace).work() // expires in the pause: given up only from the resume's grace
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, assign.Run, func(model.Run) bool { return true }).State)

	awaitTimer(t, armed, isGrace).work()
	endedWith(t, application, assign.Run, model.SummaryLostAgent)
}

// The hello of a session an admin forgot records nothing it holds: its running run is errored
// "lost the agent" and the agent is told to stop it (B85).
func TestAForgottenSessionsHelloStopsWhatItHolds(t *testing.T) {
	t.Parallel()
	afterFunc, _ := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	require.NoError(t, agent.Connection.Close())
	require.Eventually(t, func() bool { // the record shows the disconnect after the hub ended the connection
		listed, err := application.Agents.List(t.Context())
		require.NoError(t, err)
		return listed[0].DisconnectedAt != nil
	}, 5*time.Second, 10*time.Millisecond)
	_, err := application.Client(t, testapplication.AdminKey).ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: keyID}, nil)
	require.NoError(t, err)

	back := hello // the stopped agent wakes up, with an outcome of its run
	back.Holding = []json.RawMessage{json.RawMessage(`{"run":"` + assign.Run.String() + `","fence":1,` +
		`"outcome":{"verdict":"green","exitCode":0,"summary":""},"digest":"","logBytes":0,"stages":{}}`)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Empty(t, again.Hello(back).Assignments)
	endedWith(t, application, assign.Run, model.SummaryLostAgent)
	var settled protocol.Settled
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, assign.Run, settled.Run)
}
