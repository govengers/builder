package service_test

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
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
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, assign.Assignment, func(model.Run) bool { return true }).State)

	require.NoError(t, again.Connection.Close())
	awaitTimer(t, armed, isGrace).work()
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)
}

// A verdict the agent kept through its fence, of a run the grace gave away meanwhile, lands
// nowhere: held in the hello or sent as finished, it is answered settled and the run keeps its
// end (B85, B86).
func TestAVerdictOfARunGivenAwayIsSettledAndChangesNothing(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc})
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	require.NoError(t, agent.Connection.Close())
	awaitTimer(t, armed, isGrace).work()
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)

	green := `{"assignment":"` + assign.Assignment.String() + `","fence":` + strconv.FormatInt(assign.Fence, 10) +
		`,"outcome":{"verdict":"green","exitCode":0,"summary":""},"digest":"","logBytes":0,"stages":{}}`
	back := hello
	back.Holding = []json.RawMessage{json.RawMessage(green)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(back)
	var settled protocol.Settled
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: assign.Assignment, Fence: assign.Fence, State: "finished"}, settled)

	exit := 0
	again.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, assign.Assignment, settled.Assignment)
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)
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
	endedWith(t, application, assign.Assignment, model.SummaryAgentDidNotReport)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, assign.Assignment, settled.Assignment)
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
		fences[assign.Assignment] = assign.Fence
	}
	abandoned, held, lost := runs[0], runs[1], runs[2]

	sameSession := hello
	sameSession.Abandoned = []protocol.AssignmentFence{{Assignment: abandoned, Fence: fences[abandoned]}}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := again.Hello(sameSession)
	for _, delivered := range welcome.Assignments {
		require.NotEqual(t, abandoned, delivered.Assignment, "an abandoned run is not delivered again")
	}
	endedWith(t, application, abandoned, model.SummaryLostAgent)

	restarted := testapplication.NewHello() // a new session
	restarted.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + held.String() + `","fence":1,` +
		`"outcome":{"verdict":"green","exitCode":0,"summary":""},"digest":"","logBytes":0,"stages":{},"load":{"neighbours":3}}`)}
	third := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Empty(t, third.Hello(restarted).Assignments)
	recorded := awaitRun(t, application, held, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, recorded.Verdict, "the held outcome of the earlier session")
	require.Equal(t, &model.Load{Neighbours: new(int64(3))}, recorded.Load, "with the load the agent kept (B133)")
	endedWith(t, application, lost, model.SummaryAgentRestarted)
}

// A held run the record does not know is told to stop and reported (B86).
func TestAHeldRunTheRecordDoesNotKnowIsSettledAndReported(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	unknown := uuid.New()
	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + unknown.String() + `","fence":3}`)}
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)

	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, unknown, settled.Assignment)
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
	endedWith(t, application, assign.Assignment, model.SummaryAgentRevoked)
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
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, assign.Assignment, func(model.Run) bool { return true }).State)

	awaitTimer(t, armed, isGrace).work()
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)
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
	// The record shows the disconnect after the hub ended the connection: a look every 10 ms, each
	// bounded at 5 s, at most 5 s in all.
	for deadline, last := time.Now().Add(5*time.Second), "no look answered within 5 s"; ; {
		look, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		listed, err := application.Agents.List(look)
		answered := look.Err() == nil
		cancel()
		if answered {
			require.NoError(t, err)
			if listed[0].DisconnectedAt != nil {
				break
			}
			last = "the record still held agent " + keyID.String() + " connected"
		}
		if time.Now().After(deadline) {
			t.Fatalf("the record showed no disconnect within 5 s; %s", last)
		}
		time.Sleep(10 * time.Millisecond) //nolint:forbidigo // the record has no event for a test's look
	}
	_, err := application.Client(t, testapplication.AdminKey).ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: keyID}, nil)
	require.NoError(t, err)

	back := hello // the stopped agent wakes up, with an outcome of its run
	back.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + assign.Assignment.String() + `","fence":1,` +
		`"outcome":{"verdict":"green","exitCode":0,"summary":""},"digest":"","logBytes":0,"stages":{}}`)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Empty(t, again.Hello(back).Assignments)
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)
	var settled protocol.Settled
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, assign.Assignment, settled.Assignment)
}

// A grace callback that fired before a hello, or before a newer grace was armed, acts on nothing:
// only the agent's current grace gives its runs away (B85).
func TestAStaleGraceCallbackActsOnNothing(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc})
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)

	require.NoError(t, agent.Connection.Close())
	first := awaitTimer(t, armed, isGrace) // it fires, but its callback is late
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello) // a hello races the grace's expiry
	first.work()
	require.NoError(t, again.Connection.Close())
	second := awaitTimer(t, armed, isGrace)
	first.work()                       // again, after a newer grace was armed
	time.Sleep(200 * time.Millisecond) //nolint:forbidigo // nothing happens is what the test shows
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, assign.Assignment, func(model.Run) bool { return true }).State)

	second.work()
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)
}

// A revocation of an agent without a connection that no feed delivered (the server was paused) is
// found at the resume: its runs end "the agent's key was revoked", without the grace (B82).
func TestARevocationMissedInAPauseEndsTheRunsAtTheResume(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	afterFunc, _ := deadlines()
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait,
		Execution: testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc},
	})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	require.NoError(t, agent.Connection.Close())
	require.Eventually(t, func() bool { return !application.Agents.Current(keyID, 1) }, 5*time.Second, 10*time.Millisecond)

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	_, err := observer.Exec(t.Context(), `UPDATE api_keys SET revoked_at = now(), revoked_by = id WHERE id = $1`, keyID)
	require.NoError(t, err)
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)

	endedWith(t, application, assign.Assignment, model.SummaryAgentRevoked)
}

// A held run whose record went back to queued under a lower fence is told to stop and reported:
// the lost assignment B86 detects.
func TestAHeldRunTheRecordHasQueuedIsSettledAndReported(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	_, commit := project(t, application)
	run := requestRef(t, application, commit) // queued, fence 0: no agent has a free slot
	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + run.String() + `","fence":1}`)}
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)

	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: 1, State: "queued"}, settled)
	application.Events.AwaitFields(t, map[string]string{"name": "agent.unknown_run", "run.id": run.String()})
}

// A run a hello abandoned is never delivered again, even when its end's write meets a pause and
// a resume reads it running on the agent's session (B85, B86).
func TestAnAbandonedRunIsNotDeliveredAgainByAResume(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	afterFunc, _ := deadlines()
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait,
		Execution: testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	_, assign := assigned(t, application, key, hello)
	holder := connect(t, url)
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", assign.Assignment)
	require.NoError(t, err)

	abandoning := hello
	abandoning.Abandoned = []protocol.AssignmentFence{{Assignment: assign.Assignment, Fence: assign.Fence}}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Empty(t, again.Hello(abandoning).Assignments)
	awaitLockWaiter(t, holder) // the end's write waits
	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	require.NoError(t, locking.Rollback(t.Context()))
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)

	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)
	var settled protocol.Settled
	again.Read(protocol.TypeSettled, &settled) // the first frame after the welcome: no assign came
	require.Equal(t, assign.Assignment, settled.Assignment)
}

// A grace write held back by a lock does not outlive a hello: the hello waits for the attempt in
// flight, and no later attempt of that grace writes, even after the agent's next disconnect; only
// the new grace gives the run away (B85).
func TestAGraceWriteInFlightDoesNotOutliveAHello(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		// The attempt in flight outlasts the hello, the disconnect and the lock's release, unless
		// the hello waits for it.
		OnAgents: true, AgentAfterFunc: afterFunc, RecordAttemptTimeout: 3 * time.Second,
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	require.NoError(t, agent.Connection.Close())
	first := awaitTimer(t, armed, isGrace)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", assign.Assignment)
	require.NoError(t, err)
	ended := make(chan struct{})
	go func() { defer close(ended); first.work() }() // its write waits for the row lock
	awaitLockWaiter(t, holder)

	again := welcomedAfterRefusals(t, application, key, hello) // once no attempt holds the agent's lock
	require.NoError(t, again.Connection.Close())
	second := awaitTimer(t, armed, isGrace)
	require.NoError(t, locking.Rollback(t.Context()))
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the first grace's give-up went on")
	}
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, assign.Assignment, func(model.Run) bool { return true }).State)

	second.work()
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)
}

// A held run that ended is settled without a report: only its settled was lost (B86).
func TestAHeldRunThatEndedIsSettledWithoutAReport(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	_, err := application.Runs.Cancel(asAdmin(t, application), assign.Assignment)
	require.NoError(t, err)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)

	holding := hello
	holding.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + assign.Assignment.String() + `","fence":1}`)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(holding)
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, "cancelled", settled.State)
	require.Empty(t, application.Events.Matching("name", "agent.unknown_run"))
}

// welcomedAfterRefusals dials until a hello is welcomed; a dial whose hello waited too long for the
// agent's lock is closed with 1013, as the agent's own dial is (B82).
func welcomedAfterRefusals(t *testing.T, application *testapplication.Application, key string, hello protocol.Hello) *testapplication.FakeAgent {
	t.Helper()
	refused := 0
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
		agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
		agent.Send(hello)
		data, err := agent.Next(20 * time.Second)
		if err == nil {
			if frameType, _ := protocol.TypeOf(data); frameType == protocol.TypeWelcome {
				return agent
			}
		}
		var closed *websocket.CloseError
		require.ErrorAs(t, err, &closed)
		require.Equal(t, protocol.CloseTryAgain, closed.Code)
		refused++
	}
	t.Fatalf("no hello was welcomed after %d refusals", refused)
	return nil
}

// A hello that cannot take the agent's lock within the dial window, while a give-up's attempt
// holds it, is closed with 1013: the agent dials again (B82).
func TestAHelloThatWaitsForAGiveUpClosesWith1013(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, AgentAfterFunc: afterFunc, RecordAttemptTimeout: 5 * time.Second,
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	require.NoError(t, agent.Connection.Close())
	grace := awaitTimer(t, armed, isGrace)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = locking.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", assign.Assignment)
	require.NoError(t, err)
	go grace.work() // its attempt holds the agent's lock while its write waits
	awaitLockWaiter(t, holder)

	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Send(hello)
	require.Equal(t, protocol.CloseTryAgain, again.AwaitClose())
}

// A forgotten session's hello is reconciled once (B85): while its give-up is not committed, the
// session's report of the given-up run is refused and it takes no assignment; afterwards it is an
// ordinary session: it takes a new run, keeps it across a reconnect, and its outcome is recorded.
func TestAForgottenSessionIsReconciledOnce(t *testing.T) {
	t.Parallel()
	afterFunc, _ := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, AgentAfterFunc: afterFunc, RecordAttemptTimeout: 5 * time.Second,
	})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	require.NoError(t, agent.Connection.Close())
	require.Eventually(t, func() bool { return !application.Agents.Current(keyID, 1) }, 5*time.Second, 10*time.Millisecond)
	_, err := application.Client(t, testapplication.AdminKey).ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: keyID}, nil)
	require.NoError(t, err)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", assign.Assignment)
	require.NoError(t, err)

	back := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Empty(t, back.Hello(hello).Assignments) // the forgotten session; its give-up's first attempt waits for the lock, which goes within its bound
	green := 0
	back.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &green}})
	back.Capacity(2, 2, 0)
	queued := requestRef(t, application, assign.Commit)
	time.Sleep(500 * time.Millisecond) //nolint:forbidigo // nothing is assigned or recorded is what the test shows
	require.Equal(t, model.RunStateQueued, awaitRun(t, application, queued, func(model.Run) bool { return true }).State, "no assignment while pending")
	require.NoError(t, locking.Rollback(t.Context()))
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent) // not the refused green

	var next protocol.Assign
	back.Read(protocol.TypeAssign, &next) // an ordinary session now
	require.Equal(t, queued, next.Assignment)
	require.NoError(t, back.Connection.Close())
	holding := hello
	holding.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + next.Assignment.String() + `","fence":` + strconv.FormatInt(next.Fence, 10) + `}`)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(holding)
	again.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: next.Assignment, Fence: next.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &green}})
	recorded := awaitRun(t, application, next.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, recorded.Verdict, "kept across the reconnect")
}

// Overlapping forgotten hellos reconcile once: the newer supersedes the older, and no clear of an
// earlier forget erases a later forget of the same session (B85).
func TestOverlappingForgottenHellosAndARepeatedForget(t *testing.T) {
	t.Parallel()
	afterFunc, _ := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, AgentAfterFunc: afterFunc, RecordAttemptTimeout: 5 * time.Second,
	})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	admin := application.Client(t, testapplication.AdminKey)
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	forget := func(connection *testapplication.FakeAgent) {
		require.NoError(t, connection.Connection.Close())
		require.Eventually(t, func() bool {
			for generation := int64(1); generation < 10; generation++ {
				if application.Agents.Current(keyID, generation) {
					return false
				}
			}
			return true
		}, 5*time.Second, 10*time.Millisecond)
		_, err := admin.ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: keyID}, nil)
		require.NoError(t, err)
	}
	forget(agent)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", assign.Assignment)
	require.NoError(t, err)

	first := application.DialAgent(t, testapplication.AgentDial{Key: key})
	first.Hello(hello) // its reconciliation waits for the lock
	second := application.DialAgent(t, testapplication.AgentDial{Key: key})
	second.Hello(hello) // the same session again, while the first is pending
	require.NoError(t, locking.Rollback(t.Context()))
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)

	second.Capacity(2, 2, 0)
	later := requestRef(t, application, assign.Commit)
	var next protocol.Assign
	second.Read(protocol.TypeAssign, &next) // an ordinary session after the reconciliation
	require.Equal(t, later, next.Assignment)
	forget(second)          // forgotten again, the same session
	time.Sleep(time.Second) //nolint:forbidigo // a superseded reconciliation, if any, would clear now

	third := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Empty(t, third.Hello(hello).Assignments)
	endedWith(t, application, later, model.SummaryLostAgent) // the later forget stood
}
