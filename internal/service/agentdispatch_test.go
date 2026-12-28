package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	livewireclient "github.com/govengers/livewire/client"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// The dispatch of runs to agents (EXECUTION=agent, B83, B84) is driven by a fake agent over a
// real socket.

func onAgents(t *testing.T) *testapplication.Application {
	t.Helper()
	return testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
}

// awaitRun looks at the run every 10 ms, each look bounded at 5 s (a slow look is looked at
// again), until done says so, at most 20 s; a failure names the last state it read.
func awaitRun(t *testing.T, application *testapplication.Application, id uuid.UUID, done func(model.Run) bool) model.Run {
	t.Helper()
	const bound = 20 * time.Second
	deadline := time.Now().Add(bound)
	last := "no look answered within 5 s"
	for {
		look, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		read, err := application.Runs.ByID(look, id)
		answered := look.Err() == nil
		cancel()
		if answered {
			require.NoError(t, err)
			if done(*read) {
				return *read
			}
			last = "the record held it " + string(read.State)
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s never got there within %s; %s", id, bound, last)
		}
		time.Sleep(10 * time.Millisecond) //nolint:forbidigo // the record has no event for a test's look
	}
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
	require.Equal(t, run, assign.Assignment)
	require.Equal(t, int64(1), assign.Fence)
	require.Equal(t, int64(1), assign.Seq, "the connection's first assignment")
	require.Equal(t, commit, assign.Commit)
	assigned := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateRunning })
	require.Equal(t, keyID, *assigned.AgentID, "assigned to the agent in one guarded move")
	// the API names the agent, and the runs list finds the agent's running runs (the Fleet page)
	admin := application.Client(t, testapplication.AdminKey)
	item, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: run})
	require.NoError(t, err)
	require.Equal(t, &keyID, item.AgentID)
	require.Equal(t, new("agent-1"), item.AgentName)
	running, err := admin.GetRuns(t.Context(), apiclient.RunsListQuery{Filter: &apiclient.RunsFilter{Where: new(livewireclient.And(
		apiclient.RunsAgentIDEqual(keyID), apiclient.RunsStateEqual(apiclient.RunsStateRunning),
	))}})
	require.NoError(t, err)
	require.Len(t, running.Items, 1)
	require.Equal(t, run, running.Items[0].ID)
	held, err := admin.GetAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
	require.NoError(t, err)
	require.Len(t, held.Items, 1, "the agents' running runs, the Fleet page's read")
	require.Equal(t, run, held.Items[0].ID)

	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: 2, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
		Digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000",
		Load:   json.RawMessage(`{"usageUsec":1500000,"periods":10,"throttledPeriods":4,"throttledUsec":9000000,"cpuSomeUsec":800000,"neighbours":1}`),
	})
	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict, "the report of its own fence, not the other")
	require.Equal(t, finished.Load, finished.Assignment.Load, "the run's load is its assignment's (B133)")
	item, err = admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: run})
	require.NoError(t, err)
	require.Equal(t, &api.RunLoad{
		CPUSeconds: new(1.5), ThrottledPercent: new(40.0), CPUWaitSeconds: new(0.8), Neighbours: new(int64(1)),
	}, item.Load)
	held, err = admin.GetAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
	require.NoError(t, err)
	require.Empty(t, held.Items, "a finished run leaves the agents' running runs")
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: 1, State: "finished"}, settled)
	ended, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: run})
	require.NoError(t, err)
	require.Equal(t, new("agent-1"), ended.AgentName, "an ended run keeps its agent's name")
	listed, err := admin.GetRuns(t.Context(), apiclient.RunsListQuery{})
	require.NoError(t, err)
	require.Len(t, listed.Items, 1)
	require.Equal(t, new("agent-1"), listed.Items[0].AgentName, "the runs list")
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
	require.Equal(t, first, assign.Assignment)

	second := requestRef(t, application, commit)
	agent.Capacity(2, 1, 0)                            // counted before it processed seq 1: still one free in its eyes
	requireStillWaiting(t, application, agent, second) // the one free slot is seq 1's

	agent.Capacity(2, 1, 1) // processed seq 1, one slot still free
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, second, assign.Assignment)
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
	require.Equal(t, run, welcome.Assignments[0].Assignment)
	require.Equal(t, assign.Fence, welcome.Assignments[0].Fence)

	holding := hello
	holding.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + run.String() + `","fence":1}`)}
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
	admin := application.Client(t, testapplication.AdminKey)
	held, err := admin.GetAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
	require.NoError(t, err)
	require.Len(t, held.Items, 1, "the assigned run is the agent's running run")

	_, err = application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: 1, State: "cancelled"}, settled)
	held, err = admin.GetAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
	require.NoError(t, err)
	require.Empty(t, held.Items, "a cancelled run leaves the agents' running runs")
}

// An assignment whose commit lands while its agent reconnects is in the new connection's welcome:
// the welcome waits for the agent's assignments in flight (B83).
//
// The server answers a hello that waited longer than it may with 1013, and the agent dials again. A
// machine that stalls between the wait's start and the commit does the same here, so the whole
// scenario runs again then. A server whose welcome is never woken by the commit answers 1013 each time.
func TestAnAssignmentCommittedAcrossAReconnectIsInTheWelcome(t *testing.T) {
	t.Parallel()
	for range 3 {
		data, run, err := answerAcrossACommit(t)
		var closed *websocket.CloseError
		if errors.As(err, &closed) && closed.Code == protocol.CloseTryAgain {
			continue
		}
		require.NoError(t, err)
		var welcome protocol.Welcome
		require.NoError(t, protocol.Decode(data, &welcome), string(data))
		require.Len(t, welcome.Assignments, 1, "the commit is the new connection's")
		require.Equal(t, run, welcome.Assignments[0].Assignment)
		return
	}
	t.Fatal("the hello was answered 1013 every time")
}

// answerAcrossACommit dials an agent again while the write of its assignment waits for a row lock,
// lets the write go once the hello waits for it, and answers what the server said to that hello.
func answerAcrossACommit(t *testing.T) (answer []byte, run uuid.UUID, err error) {
	t.Helper()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	first := application.DialAgent(t, testapplication.AgentDial{Key: key})
	first.Hello(hello)
	_, commit := project(t, application)
	run = requestRef(t, application, commit)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", run)
	require.NoError(t, err)
	first.Capacity(2, 1, 0) // the assignment's write waits for the row lock
	awaitLockWaiter(t, holder)

	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Send(hello) // the same session reconnects meanwhile
	deadline := time.Now().Add(testapplication.AwaitDeadline)
	answered := false
	for !answered && !application.Execution.Dispatcher.WelcomeAwaitsWrites() {
		require.True(t, time.Now().Before(deadline), "the hello neither waits for the write nor is answered")
		answer, err = again.Next(time.Millisecond) //nolint:forbidigo // the pace of a loop; a server that does not wait answers now, without the run
		answered = !errors.Is(err, testapplication.ErrNoFrame)
	}
	if !answered {
		// Far below the server's bound of the wait, so a welcome that waits is still waiting after it.
		time.Sleep(200 * time.Millisecond) //nolint:forbidigo // a welcome that gives up the wait early answers now, and nothing says it did not
	}
	require.NoError(t, locking.Rollback(t.Context()))
	if !answered {
		answer, err = again.Next(testapplication.AwaitDeadline)
	}
	return answer, run, err
}

// A verdict counts only from the run's own agent: another agent's report of the run and its fence
// changes nothing (B83).
func TestAnotherAgentCannotFinishARun(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	_, otherKey := application.IssueAgentKey(t, "agent-2")
	owner := application.DialAgent(t, testapplication.AgentDial{Key: key})
	owner.Hello(testapplication.NewHello())
	other := application.DialAgent(t, testapplication.AgentDial{Key: otherKey})
	other.Hello(testapplication.NewHello())
	owner.Capacity(1, 1, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	owner.Read(protocol.TypeAssign, &assign)

	red, green := 1, 0
	other.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "red", ExitCode: &red}})
	other.AwaitTaken() // the report is taken: it is on its way, to its end without a verdict
	require.Eventually(t, func() bool { return !application.Execution.Dispatcher.VerdictPending(run) }, testapplication.AwaitDeadline, 5*time.Millisecond)
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, run, func(model.Run) bool { return true }).State)
	owner.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &green}})
	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict, "the owner's report")
}

// A repeated finished of a run that ended is answered settled, and so is a run the agent holds at
// its hello that ended meanwhile: a settled lost with a socket comes again (B86).
func TestARepeatedFinishedAndAHeldEndedRunAreSettled(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(1, 1, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	exit := 0
	finished := protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}}
	agent.Send(finished)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)

	agent.Send(finished) // its settled was lost: the agent sends it again
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: assign.Fence, State: "finished"}, settled)

	holding := hello
	holding.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + run.String() + `","fence":1}`)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(holding)
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: 1, State: "finished"}, settled)
}

// A capacity that does not decode closes the connection with 1007 (B82).
func TestAMalformedCapacityCloses(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.SendRaw(`{"type":"capacity","runs":"two"}`)
	require.Equal(t, websocket.CloseInvalidFramePayloadData, agent.AwaitClose())
}

// answerAgent is a fake agent of a test of the answers under the agents: connected, with its hello.
type answerAgent struct {
	*testapplication.FakeAgent
	key     uuid.UUID
	keyOf   string
	hello   protocol.Hello
	welcome protocol.Welcome
}

// connectAnswerAgent dials an agent of a new key that says hello with a tmpfs.
func connectAnswerAgent(t *testing.T, application *testapplication.Application, name string) *answerAgent {
	t.Helper()
	keyID, key := application.IssueAgentKey(t, name)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	hello := testapplication.NewHello()
	hello.Limits.Tmpfs = 256 << 20
	welcome := agent.Hello(hello)
	return &answerAgent{FakeAgent: agent, key: keyID, keyOf: key, hello: hello, welcome: welcome}
}

// report sends the agent's pool report of the project's image and waits until the hub has it.
func (a *answerAgent) report(t *testing.T, application *testapplication.Application, project uuid.UUID, digest string) {
	t.Helper()
	a.Send(protocol.Pool{Type: protocol.TypePool, Generation: a.welcome.PoolGeneration, Projects: []protocol.PoolProject{
		{Project: project, Digests: map[string]string{"example.com/sandbox:1": digest}},
	}})
	require.Eventually(t, func() bool { return application.Agents.PoolDigest(a.key, project, "example.com/sandbox:1") == digest },
		5*time.Second, 10*time.Millisecond)
}

// finish takes the agent's next assign and reports it ended with verdict under digest.
func (a *answerAgent) finish(t *testing.T, digest, verdict string) protocol.Assign {
	t.Helper()
	var assign protocol.Assign
	a.Read(protocol.TypeAssign, &assign)
	exit := 0
	if verdict == "red" {
		exit = 1
	}
	a.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Digest: digest, Outcome: protocol.Outcome{Verdict: verdict, ExitCode: &exit}})
	a.Capacity(2, 1, assign.Seq) // its slot free again
	return assign
}

// policyOf is the policy the leader records for the agent's runs, built from its hello.
func (a *answerAgent) policyOf() string {
	return service.AgentExecutionPolicy(model.TreeBounds{MaximumFiles: 10000, MaximumBytes: testapplication.MaximumPackBytes})(model.AgentConnection{
		Version: a.hello.Version, GoArch: a.hello.GoArch, GoLevel: a.hello.GoAMD64 + a.hello.GoARM64,
		Limits: model.AgentLimits{CPUs: a.hello.Limits.CPUs, MemoryBytes: a.hello.Limits.Memory, Processes: a.hello.Limits.Processes, TmpfsBytes: a.hello.Limits.Tmpfs},
	})
}

// keepLog writes the run's log, as the leader's copy of the agent's holds it (B89).
func keepLog(t *testing.T, application *testapplication.Application, run uuid.UUID) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(application.Execution.Logs.Path(run)), 0o750))
	require.NoError(t, os.WriteFile(application.Execution.Logs.Path(run), []byte("green\n"), 0o600))
}

// answerOf is the lookup's event of the run.
func answerOf(t *testing.T, application *testapplication.Application, run uuid.UUID) map[string]any {
	t.Helper()
	event := application.Events.AwaitFields(t, map[string]string{"name": "run.answer", "run.id": run.String()})
	return event["answer"].(map[string]any)
}

// Under EXECUTION=agent a run executed on an agent records the digest its agent reported, its
// workspace commit and the agent's execution policy, and the same tree again is answered from the
// record while a connected agent reports that digest. An agent without a report gives no key, and
// one whose report names another digest (a tag that moved) none that answers: the run executes
// (B74, B83, B91).
func TestTheRecordAnswersUnderAgentsWithTheirDigestAndPolicy(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	projectID, commit := project(t, application)
	agent := connectAnswerAgent(t, application, "agent-1")
	require.Empty(t, mustKeys(t, application, projectID), "no report yet: no key")
	digest := "sha256:" + strings.Repeat("d", 64)
	agent.report(t, application, projectID, digest)
	agent.Capacity(2, 1, 0)

	source := requestRef(t, application, commit)
	assign := agent.finish(t, digest, "green")
	require.Equal(t, digest, assign.Manifest[0].Digest)
	executed := awaitRun(t, application, source, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, digest, executed.ImageDigest)
	require.Equal(t, commit, executed.WorkspaceCommit)
	require.Equal(t, agent.policyOf(), executed.ExecutionPolicy)
	keepLog(t, application, source)

	again := requestRef(t, application, commit)
	answered := awaitRun(t, application, again, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, &source, answered.AnsweredFrom, "answered from the agent's run")
	require.Equal(t, digest, answered.ImageDigest)
	require.Equal(t, executed.ExecutionPolicy, answered.ExecutionPolicy)

	moved := "sha256:" + strings.Repeat("e", 64)
	agent.report(t, application, projectID, moved) // the tag moved: the agent's next read reports it
	third := requestRef(t, application, commit)
	require.Contains(t, answerOf(t, application, third)["reason"], "no green run", "the moved digest's key has no green")
	agent.finish(t, moved, "green")

	require.NoError(t, agent.Connection.Close())
	require.Eventually(t, func() bool { return len(mustKeys(t, application, projectID)) == 0 }, 5*time.Second, 10*time.Millisecond,
		"the report goes with the connection")
	fourth := requestRef(t, application, commit)
	require.Contains(t, answerOf(t, application, fourth)["reason"], "no executor holds the image")
}

// A pushed snapshot's run under the agents records P(T) as its workspace commit, not the pushed
// commit, and the same tree pushed again is answered (B67, B74).
func TestAPushedRunUnderAgentsRecordsItsBaseAndIsAnswered(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	projectID, _ := project(t, application)
	agent := connectAnswerAgent(t, application, "agent-1")
	digest := "sha256:" + strings.Repeat("d", 64)
	agent.report(t, application, projectID, digest)
	agent.Capacity(2, 1, 0)

	source, pushed := pushSnapshot(t, application, "package main\n")
	agent.finish(t, digest, "green")
	executed := awaitRun(t, application, source, func(run model.Run) bool { return run.State == model.RunStateFinished })
	base, err := git.BaseCommitID(executed.Tree)
	require.NoError(t, err)
	require.Equal(t, base, executed.WorkspaceCommit, "P(T)")
	require.NotEqual(t, pushed, executed.WorkspaceCommit, "not the pushed commit")
	keepLog(t, application, source)

	again, _ := pushSnapshot(t, application, "package main\n")
	answered := awaitRun(t, application, again, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, &source, answered.AnsweredFrom)
}

// With two agents whose keys differ, the newest judged run over both keys stands: a red on one
// agent after a green on the other is never hidden by that green (B74).
func TestANewerRedOfAnotherAgentIsNeverHiddenByAGreen(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	projectID, commit := project(t, application)
	first := connectAnswerAgent(t, application, "agent-1")
	first.report(t, application, projectID, "sha256:"+strings.Repeat("a", 64))
	first.Capacity(2, 1, 0)
	green := requestRef(t, application, commit)
	first.finish(t, "sha256:"+strings.Repeat("a", 64), "green")
	awaitRun(t, application, green, func(run model.Run) bool { return run.State == model.RunStateFinished })
	keepLog(t, application, green)
	require.NoError(t, first.Connection.Close()) // away while the other agent judges the tree red
	require.Eventually(t, func() bool { return len(mustKeys(t, application, projectID)) == 0 }, 5*time.Second, 10*time.Millisecond)

	second := connectAnswerAgent(t, application, "agent-2")
	second.report(t, application, projectID, "sha256:"+strings.Repeat("b", 64))
	second.Capacity(2, 1, 0)
	red := requestRef(t, application, commit)
	second.finish(t, "sha256:"+strings.Repeat("b", 64), "red")
	awaitRun(t, application, red, func(run model.Run) bool { return run.State == model.RunStateFinished })
	second.Capacity(2, 0, 1) // no slot: the next run waits

	back := application.DialAgent(t, testapplication.AgentDial{Key: first.keyOf})
	welcome := back.Hello(first.hello)
	first.FakeAgent, first.welcome = back, welcome
	first.report(t, application, projectID, "sha256:"+strings.Repeat("a", 64))
	require.Len(t, mustKeys(t, application, projectID), 2, "both agents' keys")
	third := requestRef(t, application, commit)
	answer := answerOf(t, application, third)
	require.Equal(t, false, answer["found"])
	require.Contains(t, answer["reason"], "was red", "the newest judged run over both keys stands")
}

// pushSnapshot requests a run of the project "builder" and pushes a snapshot of a tree holding
// main.go with content to it, as the CLI does; it answers the run and the pushed commit.
func pushSnapshot(t *testing.T, application *testapplication.Application, content string) (uuid.UUID, string) {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", content)
	commit := caller.Snapshot()
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	return requested.ID, commit
}

// mustKeys are the hub's executor keys of the project's image.
func mustKeys(t *testing.T, application *testapplication.Application, project uuid.UUID) []service.ExecutorKey {
	t.Helper()
	keys, err := application.Agents.ExecutorKeys(t.Context(), model.Run{ProjectID: project, Image: "example.com/sandbox:1"})
	require.NoError(t, err)
	return keys
}

// A run a server of the release before 00041 assigned after the migration (a rollback, then the
// roll forward) has no assignment row: the resume adopts it from the run's own columns, so it is
// delivered and its verdict ends it (B83, B86).
func TestAResumeAdoptsARunningRunWithoutItsAssignment(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: testapplication.ExecutionOptions{OnAgents: true},
	})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(2, 0, 1) // no free slot: the run stays queued until the pause
	_, commit := project(t, application)
	old := requestRef(t, application, commit)

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	_, err := observer.Exec(t.Context(), `UPDATE runs SET state = 'running', agent_id = $2, agent_session = $3,
		assignment_fence = 1 WHERE id = $1`, old, keyID, hello.Session) // as the release before 00041 assigns
	require.NoError(t, err)

	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, old, assign.Assignment, "delivered at the resume")
	require.Equal(t, int64(1), assign.Fence)
	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: old, Fence: 1, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	finished := awaitRun(t, application, old, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict, "its verdict ends it")
}

// A run that went to running on the agent's session while the server was paused (an assignment
// whose commit's answer was lost) is the agent's after the resume: never finished as a leftover,
// delivered before anything is dispatched; a verdict sent during the pause is written after it
// (B81, B86).
func TestAResumeDeliversTheAssignmentsTheRecordHoldsAndWritesTheVerdicts(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	failed := make(chan struct{})
	var once sync.Once
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait,
		Execution: testapplication.ExecutionOptions{OnAgents: true, AgentVerdictBackoff: func(int) time.Duration {
			once.Do(func() { close(failed) }) // asked only after a failed attempt
			return time.Second                // the ladder's first rung
		}},
	})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(2, 1, 0)
	_, commit := project(t, application)
	delivered := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	agent.Capacity(2, 0, 1)
	lost := requestRef(t, application, commit) // queued: no free slot

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	// The assignment's commit landed, its answer did not (the server's pool is paused).
	_, err := observer.Exec(t.Context(), `
		WITH assigned AS (UPDATE runs SET state = 'running', agent_id = $2 WHERE id = $1 RETURNING id)
		INSERT INTO assignments (id, run_id, kind, agent_id, agent_session, fence, state, assigned_at)
		SELECT id, id, 'command', $2, $3, 1, 'assigned', clock_timestamp() FROM assigned`, lost, keyID, hello.Session)
	require.NoError(t, err)
	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: delivered, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	testapplication.Receive(t, failed, testapplication.AwaitDeadline, "the verdict's first attempt fails on the pause")
	time.Sleep(200 * time.Millisecond) //nolint:forbidigo // whatever the failure sets off besides has this long

	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, lost, assign.Assignment, "delivered at the resume")
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, lost, func(model.Run) bool { return true }).State, "not finished as a leftover")
	finished := awaitRun(t, application, delivered, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
}

// A verdict whose writes keep failing is tried again for as long as its agent stays connected:
// a row lock held across many attempts delays it, never drops it (B66). The lock goes once three
// attempts failed on it: the backoff, asked after each failed attempt, counts them, so no wall
// clock decides how many failed. The attempt bound of a second also bounds the welcome's reads
// of the record, which a loaded runner must finish within it. The backoff is a test's 100 ms: the
// server's doubles to 16 s within a few attempts, and the next try after the lock's end could
// then land past any bound a loaded runner keeps.
func TestAVerdictIsTriedAgainWhileItsAgentStaysConnected(t *testing.T) {
	t.Parallel()
	const failedOnTheLock = 3
	var failed atomic.Int64
	thirdFailed := make(chan struct{})
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, RecordAttemptTimeout: 5 * time.Second,
		AgentVerdictBackoff: func(int) time.Duration {
			if failed.Add(1) == failedOnTheLock {
				close(thirdFailed)
			}
			return 100 * time.Millisecond
		},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(1, 1, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", run)
	require.NoError(t, err)

	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	select {
	case <-thirdFailed:
	case <-time.After(30 * time.Second):
		t.Fatalf("%d attempts of the verdict failed on the lock, not %d", failed.Load(), failedOnTheLock)
	}
	require.NoError(t, locking.Rollback(t.Context()))

	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	written := application.Events.AwaitFields(t, map[string]string{"name": "run.agent_finish", "run.id": run.String()})
	attempts, err := strconv.Atoi(fmt.Sprint(written["run"].(map[string]any)["finish_attempts"]))
	require.NoError(t, err)
	require.Greater(t, attempts, failedOnTheLock, "tried again across the lock, not dropped")
}

// A welcome that cannot wait for the agent's assignments in flight within the agent's dial window
// closes the dial with 1013: the agent dials again (B82).
func TestAWelcomeThatCannotWaitForTheAssignmentsClosesWith1013(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	first := application.DialAgent(t, testapplication.AgentDial{Key: key})
	first.Hello(hello)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = locking.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", run)
	require.NoError(t, err)
	first.Capacity(2, 1, 0) // the assignment's write waits for the row lock
	awaitLockWaiter(t, holder)

	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Send(hello)
	require.Equal(t, protocol.CloseTryAgain, again.AwaitClose())
}

// pausedLeading is a leading application with agents whose pause a test starts and ends.
func pausedLeading(t *testing.T) (*testapplication.Application, *pgx.Conn, gate) {
	t.Helper()
	return pausedLeadingWith(t, testapplication.ExecutionOptions{OnAgents: true})
}

// pausedLeadingWith is pausedLeading with the execution's options.
func pausedLeadingWith(t *testing.T, execution testapplication.ExecutionOptions) (*testapplication.Application, *pgx.Conn, gate) {
	t.Helper()
	url := maintained.Database(t)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: execution,
	})
	return application, connect(t, url), resumes
}

// A run cancelled while the server was paused is settled on its agent at the resume: the
// resynchronisation reads only the open runs (B81, B86).
func TestARunCancelledDuringAPauseIsSettledAtTheResume(t *testing.T) {
	t.Parallel()
	application, observer, resumes := pausedLeading(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(1, 1, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	_, err := observer.Exec(t.Context(), `UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1`, run)
	require.NoError(t, err)
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)

	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: assign.Fence, State: "cancelled"}, settled)
}

// A verdict waiting in its backoff is tried at once at the resume (B81). Its backoff is an hour:
// only the resume's wake can write it within the test.
func TestAResumeTriesAWaitingVerdictAtOnce(t *testing.T) {
	t.Parallel()
	backingOff := make(chan struct{})
	var once sync.Once
	application, observer, resumes := pausedLeadingWith(t, testapplication.ExecutionOptions{OnAgents: true, AgentVerdictBackoff: func(int) time.Duration {
		once.Do(func() { close(backingOff) }) // an attempt failed on the pause; the verdict waits
		return time.Hour
	}})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(1, 1, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	select {
	case <-backingOff:
	case <-time.After(30 * time.Second):
		t.Fatal("no attempt of the verdict failed on the pause")
	}
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)

	awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
}

// Another agent's report of a run never stops its owner's pending verdict: the owner's write,
// held back by a row lock, is still written once the lock goes (B83, B86). The owner's first
// attempt fails on the lock and its backoff holds the verdict pending until the other agent's
// report ended and the lock went, so no wall clock decides the order: a report that stopped the
// owner's verdict leaves it unwritten. The attempt bound of a second also bounds the welcome's
// reads of the record, which a loaded runner must finish within it.
func TestAnotherAgentsReportLeavesTheOwnersPendingVerdict(t *testing.T) {
	t.Parallel()
	ownerFailed, released := make(chan struct{}), make(chan struct{})
	var once, releasing sync.Once
	release := func() { releasing.Do(func() { close(released) }) }
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, RecordAttemptTimeout: 5 * time.Second,
		AgentVerdictBackoff: func(int) time.Duration {
			once.Do(func() {
				close(ownerFailed) // the owner's first attempt failed on the lock
				<-released         // pending until the other's report ended and the lock went, or the test ended
			})
			return 100 * time.Millisecond
		},
	})
	// A test that failed before the release opens the gate at its end, so the gated goroutine never
	// outlives the test (the application's cleanup does not wait for the held verdict). A gate
	// never lets the verdict go on its own: only the test, or its end, does.
	t.Cleanup(release)
	_, key := application.IssueAgentKey(t, "agent-1")
	otherID, otherKey := application.IssueAgentKey(t, "agent-2")
	_, commit := project(t, application)
	owner := application.DialAgent(t, testapplication.AgentDial{Key: key})
	owner.Hello(testapplication.NewHello())
	other := application.DialAgent(t, testapplication.AgentDial{Key: otherKey})
	other.Hello(testapplication.NewHello())
	owner.Capacity(1, 1, 0)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	owner.Read(protocol.TypeAssign, &assign)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", run)
	require.NoError(t, err)

	green, red := 0, 1
	owner.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &green}})
	select {
	case <-ownerFailed:
	case <-time.After(30 * time.Second):
		t.Fatal("the owner's first attempt never failed on the lock")
	}
	other.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "red", ExitCode: &red}})
	application.Events.AwaitFields(t, map[string]string{"name": "run.agent_finish", "run.id": run.String(), "agent.key": otherID.String()}) // refused
	require.NoError(t, locking.Rollback(t.Context()))
	release()

	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict, "the owner's verdict")
}

// An agent replaced under its key answers nothing from its earlier images before it reported: a
// Docker replacement never replays the green of the Docker agent before a Kubernetes red (B74,
// B91, B150).
func TestAReplacementReplaysNoGreenBeforeItsReport(t *testing.T) {
	t.Parallel()
	application := routed(t, time.Hour)
	projectID, commit := project(t, application)
	digest := "sha256:" + strings.Repeat("a", 64)
	agent := connectAnswerAgent(t, application, "agent-1")
	replace := func(runtime protocol.RuntimeName) {
		hello := testapplication.NewHello()
		hello.Limits.Tmpfs, hello.Runtime = agent.hello.Limits.Tmpfs, runtime
		next := application.DialAgent(t, testapplication.AgentDial{Key: agent.keyOf})
		agent.FakeAgent, agent.hello, agent.welcome = next, hello, next.Hello(hello)
	}
	judged := func(verdict string) {
		agent.report(t, application, projectID, digest)
		agent.Capacity(2, 1, 0)
		run := requestRef(t, application, commit)
		agent.finish(t, digest, verdict)
		awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
		keepLog(t, application, run)
	}

	judged("green")
	replace(model.RuntimeKubernetes)
	judged("red")
	replace(model.RuntimeDocker)
	agent.Capacity(2, 1, 0)
	third := requestRef(t, application, commit)
	require.Equal(t, false, answerOf(t, application, third)["found"], "no earlier green answers it")
	requireQueued(t, application, third)

	agent.report(t, application, projectID, digest)
	awaitRun(t, application, third, func(run model.Run) bool { return run.State != model.RunStateQueued })
}

// A draining agent's slots go at once, and it hears `drained` only once no assignment of it is
// being written any more, after the one that was (B153). A new connection asks again.
func TestADrainingAgentHearsDrainedAfterWhatWasOnItsWay(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", run)
	require.NoError(t, err)
	agent.Capacity(2, 2, 0) // the assignment's write waits for the row lock
	awaitLockWaiter(t, holder)

	draining := protocol.CapacityReport{Type: protocol.TypeCapacity, Occupied: []uuid.UUID{}, Draining: true}
	agent.Send(draining)
	noFrameButTargets(t, agent, 3*time.Second) // an assignment is being written
	require.NoError(t, locking.Rollback(t.Context()))

	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, run, assign.Assignment)
	var drained protocol.Drained
	agent.Read(protocol.TypeDrained, &drained)
	next := requestRef(t, application, commit)
	agent.Send(protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: 2, Free: 1, SeenSeq: 1, Occupied: []uuid.UUID{run}})
	noFrameButTargets(t, agent, time.Second) // no assignment after `drained`, whatever a report says
	require.Equal(t, model.RunStateQueued, awaitRun(t, application, next, func(model.Run) bool { return true }).State)

	hello.Capacity = protocol.Capacity{Draining: true}
	hello.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + run.String() + `","fence":1}`)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	again.Read(protocol.TypeDrained, &drained)
}

// noFrameButTargets reads for within and fails at any frame but the pool's targets.
func noFrameButTargets(t *testing.T, agent *testapplication.FakeAgent, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		frame, err := agent.Next(time.Until(deadline))
		if errors.Is(err, testapplication.ErrNoFrame) {
			return
		}
		require.NoError(t, err)
		kind, err := protocol.TypeOf(frame)
		require.NoError(t, err)
		require.Equal(t, protocol.TypePoolTargets, kind, string(frame))
	}
}

// lost is a connected agent and the assignment the record holds for it that its connection does not have.
type lost struct {
	agent    *testapplication.FakeAgent
	agentKey uuid.UUID
	key      string
	hello    protocol.Hello
	assigned *model.Run
}

// drainingWithout is an agent that is connected and has no free slot yet, and a run that the record
// holds as its own while its connection does not have it: an assignment whose commit's answer was
// lost.
func drainingWithout(t *testing.T, application *testapplication.Application) lost {
	t.Helper()
	agentKey, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	assigned, err := application.Runs.Assign(t.Context(), run, service.AgentTake{
		Agent: agentKey, Session: hello.Session, Taken: time.Now(), Digest: func(uuid.UUID, string) string { return "" },
	})
	require.NoError(t, err)
	return lost{agent: agent, agentKey: agentKey, key: key, hello: hello, assigned: assigned}
}

var drainingReport = protocol.CapacityReport{Type: protocol.TypeCapacity, Occupied: []uuid.UUID{}, Draining: true}

// `drained` follows the assignments the record holds for the connection's agent, also one the
// dispatch never learned it committed (B153).
func TestADrainedAnswerFollowsAnAssignmentWhoseAnswerWasLost(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	made := drainingWithout(t, application)
	agent, assigned := made.agent, made.assigned

	agent.Send(drainingReport)

	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, assigned.ID, assign.Assignment)
	var drained protocol.Drained
	agent.Read(protocol.TypeDrained, &drained)
}

// A paused server answers no drain: what it committed it cannot know.
func TestAPausedServerAnswersNoDrain(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	made := drainingWithout(t, application)
	agent, assigned := made.agent, made.assigned
	application.Execution.Dispatcher.Pause()

	agent.Send(drainingReport)

	noFrameButTargets(t, agent, time.Second)
	application.Resume(t, application.Execution.Dispatcher)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, assigned.ID, assign.Assignment)
	var drained protocol.Drained
	agent.Read(protocol.TypeDrained, &drained)
}

// An assignment an agent holds of an earlier fence is not the one the record holds: the welcome
// delivers that one before `drained`.
func TestADrainingAgentThatHoldsAnEarlierFenceGetsTheCurrentOne(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	made := drainingWithout(t, application)
	agentKey, hello, assigned, key := made.agentKey, made.hello, made.assigned, made.key
	moved, err := application.Runs.ImageMovedOnAgent(t.Context(), assigned.ID, agentKey, assigned.Fence(),
		map[string]string{assigned.Image: "sha256:" + strings.Repeat("b", 64)})
	require.NoError(t, err)
	hello.Capacity = protocol.Capacity{Draining: true}
	hello.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + assigned.ID.String() + `","fence":1}`)}

	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := again.Hello(hello)

	require.Len(t, welcome.Assignments, 1)
	require.Equal(t, moved.Fence(), welcome.Assignments[0].Fence)
	var drained protocol.Drained
	again.Read(protocol.TypeDrained, &drained)
}

// A drain reported while a reassignment is being written is answered once that write sent its
// assign.
func TestADrainedAnswerFollowsAReassignment(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	agent.Capacity(2, 2, 0)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	holder := connect(t, application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", run)
	require.NoError(t, err)
	stored, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	agent.Send(protocol.Stale{Type: protocol.TypeStale, Assignment: run, Fence: assign.Fence, Digests: map[string]string{stored.Image: "sha256:" + strings.Repeat("b", 64)}})
	awaitLockWaiter(t, holder) // the move's write is in flight

	agent.Send(drainingReport)

	noFrameButTargets(t, agent, time.Second)
	require.NoError(t, locking.Rollback(t.Context()))
	var next protocol.Assign
	agent.Read(protocol.TypeAssign, &next)
	require.Equal(t, assign.Fence+1, next.Fence)
	var drained protocol.Drained
	agent.Read(protocol.TypeDrained, &drained)
}

// A drain reported while a real leader is paused waits, and is answered once the server leads
// again: the dispatch resumes before that, so the start of the leading has to wake it (B81, B153).
func TestADrainReportedWhilePausedIsAnsweredOnceTheServerLeadsAgain(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	// after the pause no change feed listens again until the test ends: `drained` must not need one
	var listensHeld atomic.Bool
	release := make(chan struct{})
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait,
		Execution: testapplication.ExecutionOptions{OnAgents: true},
		BeforeStatement: func(_ *pgx.Conn, statement string) {
			if listensHeld.Load() && strings.HasPrefix(strings.ToUpper(statement), "LISTEN") {
				<-release
			}
		},
	})
	t.Cleanup(func() { close(release) }) // before the application's stop, which waits for the feeds
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	listensHeld.Store(true)
	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)

	agent.Send(drainingReport)

	noFrameButTargets(t, agent, time.Second)
	close(resumes)
	var drained protocol.Drained
	agent.Read(protocol.TypeDrained, &drained)
}

// A green run whose command wrote nothing has an empty log on disk before its verdict is in the
// record, so it answers the next run of its key (B74), with its logEnd or with the bound alone.
func TestARunThatWroteNothingAnswersTheNext(t *testing.T) {
	t.Parallel()
	for name, logEnd := range map[string]bool{"with its logEnd": true, "at the bound": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			timer, armed := deadlines()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: timer})
			projectID, commit := project(t, application)
			agent := connectAnswerAgent(t, application, "agent-1")
			digest := "sha256:" + strings.Repeat("d", 64)
			agent.report(t, application, projectID, digest)
			agent.Capacity(2, 1, 0)
			first := requestRef(t, application, commit)
			assign := agent.finish(t, digest, "green")
			awaitRun(t, application, first, func(run model.Run) bool { return run.State == model.RunStateFinished })
			require.FileExists(t, application.Execution.Logs.Path(first))
			bound := awaitTimer(t, armed, func(delay time.Duration) bool { return delay == time.Minute })
			if logEnd {
				agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence})
			} else {
				bound.work()
			}
			require.Eventually(t, func() bool {
				look, err := application.Execution.Logs.Look(first, 1, first)
				return err == nil && !look.Claimed
			}, 5*time.Second, 10*time.Millisecond)

			again := requestRef(t, application, commit)

			result := awaitRun(t, application, again, func(run model.Run) bool {
				return run.State == model.RunStateFinished || run.State == model.RunStateRunning
			})
			require.Equal(t, &first, result.AnsweredFrom)
		})
	}
}

// With EXECUTION=server a new units run is refused (B80), planner or not.
func TestServerExecutionRefusesAUnitsRunOfTheTestApplication(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{AgentUnits: &planOf{units: 1}, ServerExecutes: true})
	id, _ := project(t, application)
	_, err := application.Pool.Exec(t.Context(), "UPDATE recipes SET command = NULL, units = $2 WHERE project_id = $1", id, unitsDeclaration)
	require.NoError(t, err)

	_, err = application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)

	var refusal *livewireclient.Error
	require.ErrorAs(t, err, &refusal)
	require.Contains(t, refusal.Fields["recipe"], "only on agents")
}
