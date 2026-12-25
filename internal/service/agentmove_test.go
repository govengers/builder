package service_test

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// A command run whose sandbox its agent could not prepare goes to another agent, once.

// oneAgent is a connected agent with a run assigned to it.
func oneAgent(t *testing.T, application *testapplication.Application) (first *answerAgent, assign protocol.Assign) {
	t.Helper()
	_, commit := project(t, application)
	first = connectAnswerAgent(t, application, "agent-1")
	first.Capacity(1, 1, 0)
	requestRef(t, application, commit)
	first.Read(protocol.TypeAssign, &assign)
	return first, assign
}

// twoAgents are two connected agents with a run assigned to the first; the second has no free slot
// yet.
func twoAgents(t *testing.T, application *testapplication.Application) (first, second *answerAgent, assign protocol.Assign) {
	t.Helper()
	second = connectAnswerAgent(t, application, "agent-2")
	second.Capacity(1, 0, 0)
	first, assign = oneAgent(t, application)
	return first, second, assign
}

// unprepared is the agent's finished for a sandbox it could not prepare at stage.
func unprepared(assign protocol.Assign, stage model.PreparationStage, summary string) protocol.Finished {
	return protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence,
		Outcome:    protocol.Outcome{Verdict: "errored", Summary: summary},
		Unprepared: &model.Unprepared{Stage: stage, Timeout: true},
	}
}

func ended(run model.Run) bool { return run.State == model.RunStateFinished }

// The run goes back to the queue with its fence raised, keeps its place there and ends with what
// the second agent's command said; the first agent is settled and the record says why it left.
func TestARunWhoseSandboxCouldNotBePreparedGoesToAnotherAgent(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, second, assign := twoAgents(t, application)
	run := assign.Assignment
	queuedAt := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateRunning }).QueuedAt

	report := unprepared(assign, model.PreparationContainer, "the sandbox could not be prepared")
	report.Stages = json.RawMessage(`{"image":999999}`) // what stays behind of the first agent
	first.Send(report)
	var settled protocol.Settled
	first.Read(protocol.TypeSettled, &settled)
	require.Equal(t, assign.Fence, settled.Fence)
	require.Equal(t, string(model.RunStateQueued), settled.State)
	first.Capacity(1, 1, assign.Seq) // free again, and never given this run a second time
	queued := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateQueued })
	require.Equal(t, queuedAt, queued.QueuedAt, "it keeps its place")
	require.Nil(t, queued.StartedAt)
	require.NotNil(t, queued.Moved())
	require.Equal(t, "agent-1", queued.Moved().Name)
	noFrameButTargets(t, first.FakeAgent, 300*time.Millisecond)

	first.Send(report) // its settled was lost
	first.Read(protocol.TypeSettled, &settled)

	second.Capacity(1, 1, 0)
	again := second.finish(t, "", "green")
	require.Greater(t, again.Fence, assign.Fence+1)
	green := awaitRun(t, application, run, ended)
	require.Equal(t, model.VerdictGreen, green.Verdict)
	require.Equal(t, queuedAt, green.QueuedAt)
	require.NotNil(t, green.Moved())
	require.Equal(t, "the sandbox could not be prepared", green.Moved().Reason)
	item, err := application.Client(t, testapplication.AdminKey).GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: run})
	require.NoError(t, err)
	require.NotNil(t, item.Moved, "the read says it moved")
	require.Equal(t, "agent-1", item.Moved.AgentName)
	passed := map[model.Stage]bool{}
	for _, stage := range green.StageDurations() {
		require.False(t, passed[stage.Stage], "%s twice", stage.Stage)
		passed[stage.Stage] = true
		require.GreaterOrEqual(t, stage.Duration, time.Duration(0), stage.Stage)
		require.Less(t, stage.Duration, time.Minute, "%s is the first agent's", stage.Stage)
	}
}

// The log is the second agent's from its start, also where the first one had opened it.
func TestAMovedRunsLogIsItsSecondAgents(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, second, assign := twoAgents(t, application)
	run := assign.Assignment
	first.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: run, Fence: assign.Fence})
	first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
	second.Capacity(1, 1, 0)
	var again protocol.Assign
	second.Read(protocol.TypeAssign, &again)
	second.SendLog(protocol.LogBytes{Assignment: run, Fence: again.Fence, Data: []byte("done")})
	exit := 0
	second.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: again.Fence, LogBytes: 4, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	require.Equal(t, model.VerdictGreen, awaitRun(t, application, run, ended).Verdict)
	data, err := os.ReadFile(application.Execution.Logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, "done", string(data))
}

// A run whose log holds a byte of the first agent stays with it, also where its report says it
// wrote none: nobody reads that host's log as the job's.
func TestARunWithBytesOfItsFirstAgentsLogDoesNotMove(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, _, assign := twoAgents(t, application)
	run := assign.Assignment
	first.SendLog(protocol.LogBytes{Assignment: run, Fence: assign.Fence, Data: []byte("host")})
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(application.Execution.Logs.Path(run))
		return err == nil && string(data) == "host"
	}, 5*time.Second, 10*time.Millisecond)
	first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
	errored := awaitRun(t, application, run, ended)
	require.Equal(t, "it failed", errored.Summary)
	require.Nil(t, errored.Moved())
}

// What the first agent sends of its log after the run left it goes nowhere.
func TestTheFirstAgentsLateLogIsNotTheRuns(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, second, assign := twoAgents(t, application)
	run := assign.Assignment
	first.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: run, Fence: assign.Fence})
	first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
	var settled protocol.Settled
	first.Read(protocol.TypeSettled, &settled)
	first.SendLog(protocol.LogBytes{Assignment: run, Fence: assign.Fence, Data: []byte("late")})
	first.Capacity(1, 1, assign.Seq)
	first.AwaitTaken() // the late bytes are dealt with: they are written, or dropped, as they are read
	data, err := os.ReadFile(application.Execution.Logs.Path(run))
	if !errors.Is(err, fs.ErrNotExist) {
		require.NoError(t, err)
	}
	require.Empty(t, string(data), "nothing of it is kept while the run waits")
	second.Capacity(1, 1, 0)
	var again protocol.Assign
	second.Read(protocol.TypeAssign, &again)
	second.SendLog(protocol.LogBytes{Assignment: run, Fence: again.Fence, Data: []byte("done")})
	exit := 0
	second.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: again.Fence, LogBytes: 4, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	awaitRun(t, application, run, ended)
	data, err = os.ReadFile(application.Execution.Logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, "done", string(data))
}

// It moves once: a second agent that cannot prepare it either ends it errored, with both reasons.
func TestARunMovesOnce(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, second, assign := twoAgents(t, application)
	run := assign.Assignment
	first.Send(unprepared(assign, model.PreparationNetwork, "no network there"))
	first.Capacity(1, 1, assign.Seq)
	second.Capacity(1, 1, 0)
	var again protocol.Assign
	second.Read(protocol.TypeAssign, &again)
	second.Send(unprepared(again, model.PreparationContainer, "no container here"))
	errored := awaitRun(t, application, run, ended)
	require.Equal(t, model.VerdictErrored, errored.Verdict)
	require.Equal(t, "no container here; first on agent-1: no network there", errored.Summary)
}

// With no other agent to take it the run ends errored at once, and so does one whose report names
// a claimed sandbox: its command may have started. A verdict beside `unprepared` is never taken.
func TestAnUnpreparedRunStaysWhereItIs(t *testing.T) {
	t.Parallel()
	zero := 0
	for name, test := range map[string]struct {
		alone   bool
		shape   func(finished *protocol.Finished)
		summary string
	}{
		"no other agent": {alone: true, shape: func(*protocol.Finished) {}, summary: "it failed"},
		"a log it wrote": {shape: func(finished *protocol.Finished) { finished.LogBytes = 4 }, summary: "it failed"},
		"a claimed sandbox": {shape: func(finished *protocol.Finished) {
			finished.Stages = json.RawMessage(`{"claim":1}`)
		}, summary: "it failed"},
		"a green beside it": {alone: true, shape: func(finished *protocol.Finished) {
			finished.Outcome = protocol.Outcome{Verdict: "green", ExitCode: &zero}
		}, summary: "the agent reported a verdict for a sandbox it could not prepare"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := onAgents(t)
			var first *answerAgent
			var assign protocol.Assign
			if test.alone {
				first, assign = oneAgent(t, application)
			} else {
				first, _, assign = twoAgents(t, application)
			}
			run := assign.Assignment
			finished := unprepared(assign, model.PreparationContainer, "it failed")
			test.shape(&finished)
			first.Send(finished)
			if finished.LogBytes > 0 {
				first.SendLog(protocol.LogBytes{Assignment: run, Fence: assign.Fence, Data: []byte("host")})
			}
			errored := awaitRun(t, application, run, ended)
			require.Equal(t, model.VerdictErrored, errored.Verdict)
			require.Equal(t, test.summary, errored.Summary)
			require.Nil(t, errored.Moved())
		})
	}
}

// A cancel wins over the move: the queued run is cancelled and goes to no agent.
func TestACancelledMovedRunGoesNowhere(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, second, assign := twoAgents(t, application)
	run := assign.Assignment
	first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
	awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateQueued })
	_, err := application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	second.Capacity(1, 1, 0)
	noFrameButTargets(t, second.FakeAgent, 300*time.Millisecond)
}

// A moved run whose other agent goes away ends errored with what its first one said, after the
// wait for an agent, not at once.
func TestAMovedRunWithNobodyLeftEndsAfterTheWait(t *testing.T) {
	t.Parallel()
	const wait = 2 * time.Second
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentImageWait: wait})
	first, second, assign := twoAgents(t, application)
	run := assign.Assignment
	first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
	first.Capacity(1, 1, assign.Seq)
	awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateQueued })
	began := time.Now()
	require.NoError(t, second.Connection.Close())
	errored := awaitRun(t, application, run, ended)
	require.Equal(t, model.VerdictErrored, errored.Verdict)
	require.Contains(t, errored.Summary, "it failed")
	require.GreaterOrEqual(t, time.Since(began), wait/2)
}

// Another agent is one that may take the run: one whose key is bound to other projects (B175) is
// none, and the run ends errored at once.
func TestARunDoesNotMoveToAnAgentOfOtherProjects(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, assign := oneAgent(t, application)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "other", Image: "example.com/sandbox:1",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	issued, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: "agent-2", Role: api.RoleAgent, Projects: []string{"other"}}, nil)
	require.NoError(t, err)
	bound := application.DialAgent(t, testapplication.AgentDial{Key: issued.Key})
	bound.Hello(testapplication.NewHello())
	bound.Capacity(1, 1, 0)
	first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
	errored := awaitRun(t, application, assign.Assignment, ended)
	require.Equal(t, model.VerdictErrored, errored.Verdict)
	require.Equal(t, "it failed", errored.Summary)
	require.Nil(t, errored.Moved())
}

// Another agent is one that holds the run's image where an agent says it does, and one that says
// with its hello that it holds its slots back is none.
func TestARunDoesNotMoveToAnAgentThatCannotRunIt(t *testing.T) {
	t.Parallel()
	for name, other := range map[string]func(t *testing.T, application *testapplication.Application, first *answerAgent, project uuid.UUID){
		"it holds no image": func(t *testing.T, application *testapplication.Application, first *answerAgent, project uuid.UUID) {
			connectAnswerAgent(t, application, "agent-2").Capacity(1, 1, 0)
			first.report(t, application, project, testapplication.DigestOf("example.com/sandbox:1"))
		},
		"its hello holds its slots back": func(t *testing.T, application *testapplication.Application, _ *answerAgent, _ uuid.UUID) {
			_, key := application.IssueAgentKey(t, "agent-2")
			held := application.DialAgent(t, testapplication.AgentDial{Key: key})
			hello := testapplication.NewHello()
			hello.Capacity.Unprepared = "network failed"
			held.Hello(hello)
			listed, err := application.Client(t, testapplication.AdminKey).GetAgents(t.Context())
			require.NoError(t, err)
			said := slices.ContainsFunc(listed.Items, func(item api.AgentItem) bool { return item.Unprepared == "network failed" })
			require.True(t, said, "the listing says why from the hello on")
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := onAgents(t)
			first, assign := oneAgent(t, application)
			run := awaitRun(t, application, assign.Assignment, func(model.Run) bool { return true })
			other(t, application, first, run.ProjectID)
			first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
			errored := awaitRun(t, application, run.ID, ended)
			require.Equal(t, "it failed", errored.Summary)
			require.Nil(t, errored.Moved())
		})
	}
}

// A move whose write landed without the dispatch hearing of it, as with a lost answer, is taken as
// made when the record refuses the report: the first agent is settled and the second is given the run.
func TestAMoveAlreadyWrittenIsTakenAsMade(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, second, assign := twoAgents(t, application)
	second.Capacity(1, 1, 0)
	_, err := application.Runs.MoveOffAgent(t.Context(), assign.Assignment, model.Moved{Agent: first.key, Reason: "it failed"}, assign.Fence)
	require.NoError(t, err)
	first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
	var settled protocol.Settled
	first.Read(protocol.TypeSettled, &settled)
	var again protocol.Assign
	second.Read(protocol.TypeAssign, &again)
	require.Equal(t, assign.Assignment, again.Assignment)
}

// The move is written on the agent's key, as its verdict is: one bound to other projects meanwhile,
// or revoked, moves nothing.
func TestAKeyThatMayNotJudgeTheRunDoesNotMoveIt(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, assign := oneAgent(t, application)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "other", Image: "example.com/sandbox:1",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	_, err = admin.SetKeyProjects(t.Context(), apiclient.SetKeyProjectsParameters{ID: first.key}, api.SetKeyProjectsRequest{Projects: []string{"other"}}, nil)
	require.NoError(t, err)
	_, err = application.Runs.MoveOffAgent(t.Context(), assign.Assignment, model.Moved{Agent: first.key, Reason: "it failed"}, assign.Fence)
	require.ErrorIs(t, err, model.ErrKeyExcludes)
	require.Nil(t, awaitRun(t, application, assign.Assignment, func(model.Run) bool { return true }).Moved())
}
