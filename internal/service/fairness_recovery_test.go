package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// scheduledAgents are a Dispatcher's Agents that only give slots away: the server's Scheduler,
// whose starts the test reads.
type scheduledAgents struct {
	*fakeAgents
	scheduler *service.Scheduler
	starts    chan uuid.UUID
}

func newScheduledAgents(t *testing.T, slots int) scheduledAgents {
	t.Helper()
	starts := make(chan uuid.UUID, 8)
	scheduler, err := service.NewScheduler(&service.SchedulerOptions{Slots: slots, Start: func(run uuid.UUID) { starts <- run }})
	require.NoError(t, err)
	return scheduledAgents{fakeAgents: &fakeAgents{}, scheduler: scheduler, starts: starts}
}

func (a scheduledAgents) Offer(run model.Run, queuedAt time.Time) {
	a.scheduler.Offer(run.ID, run.ProjectID, queuedAt)
}
func (a scheduledAgents) Pause(paused bool)              { a.scheduler.Pause(paused) }
func (a scheduledAgents) Hold(held bool)                 { a.scheduler.Hold(held) }
func (a scheduledAgents) Limit(limits map[uuid.UUID]int) { a.scheduler.Limit(limits) }
func (scheduledAgents) Executing() []uuid.UUID           { return nil }

func (a scheduledAgents) started(t *testing.T) uuid.UUID {
	t.Helper()
	return testapplication.Receive(t, a.starts, testapplication.AwaitDeadline, "starts")
}

func (a scheduledAgents) requireNoStart(t *testing.T) {
	t.Helper()
	select {
	case run := <-a.starts:
		t.Fatalf("run %s started", run)
	case <-time.After(500 * time.Millisecond):
	}
}

func limitToOne(t *testing.T, application *testapplication.Application, project string) {
	t.Helper()
	one := 1
	_, err := application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: project},
		api.UpdateProjectRequest{MaximumRunning: &one}, nil)
	require.NoError(t, err)
}

// The runs a start finds queued are all among the turns before the first slot is given away.
func TestRecoveredRunsStartInTheirTurnsAfterAStart(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	_, requestOther := secondProject(t, application)
	older, younger, other := requestRef(t, application, commit), requestRef(t, application, commit), requestOther()
	agents := newScheduledAgents(t, 2)
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: scriptedFeed{}, agents: agents})
	runDispatcher(t, dispatcher)

	require.ElementsMatch(t, []uuid.UUID{older, other}, []uuid.UUID{agents.started(t), agents.started(t)},
		"one slot to each project, not both to the older runs' one")
	agents.scheduler.Done(older)
	require.Equal(t, younger, agents.started(t))
}

// Until the limits were read once no run starts, however it reaches the dispatcher; the read is
// tried again.
func TestNoRunStartsBeforeTheLimitsWereRead(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	refusing := application.NewRefusingRuns(t)
	changes := make(chan livewire.Change)
	afterFunc, armed := timers()
	agents := newScheduledAgents(t, 2)
	dispatcher, _ := newDispatcher(t, application, dispatching{
		runs: refusing.Service, afterFunc: afterFunc, agents: agents,
		feed: scriptedFeed{listening: func() { refusing.Refuse.Store(true) }, changes: changes},
	})
	runDispatcher(t, dispatcher)
	application.Events.AwaitFields(t, map[string]string{"name": "run.resync", "outcome": "failure"})
	retry := testapplication.Receive(t, armed, testapplication.AwaitDeadline, "armed")
	refusing.Refuse.Store(false)

	run := requestRef(t, application, commit)
	testapplication.Send(t, changes, changed(run), testapplication.AwaitDeadline, "changes")
	application.Events.AwaitFields(t, map[string]string{"name": "run.change", "run.id": run.String(), "outcome": "success"})
	agents.requireNoStart(t)
	retry()
	require.Equal(t, run, agents.started(t))
}

// A resume reads the limits again before a slot is given away: a limit set while the server did
// not lead holds, whether or not its change was heard.
func TestAResumeReadsTheLimitsBeforeAnyRunStarts(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	changes := make(chan livewire.Change)
	agents := newScheduledAgents(t, 2)
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: scriptedFeed{changes: changes}, agents: agents})
	runDispatcher(t, dispatcher)
	application.Events.AwaitFields(t, map[string]string{"name": "run.resync", "outcome": "success"})
	holders := []uuid.UUID{uuid.New(), uuid.New()}
	for _, holder := range holders {
		agents.scheduler.Reserve(holder)
	}
	for range 2 {
		testapplication.Send(t, changes, changed(requestRef(t, application, commit)), testapplication.AwaitDeadline, "changes")
	}
	require.Eventually(t, func() bool {
		_, waiting := agents.scheduler.Counts()
		return waiting == 2
	}, 10*time.Second, 5*time.Millisecond)
	dispatcher.Pause()
	for _, holder := range holders {
		agents.scheduler.Done(holder)
	}
	limitToOne(t, application, "builder")

	require.NoError(t, dispatcher.Resume(context.WithoutCancel(t.Context())))

	agents.started(t)
	agents.requireNoStart(t)
}

func same(agent *testapplication.FakeAgent) func() *testapplication.FakeAgent {
	return func() *testapplication.FakeAgent { return agent }
}

// takenUp is an application on agents with a project limited to one run, whose one run an agent
// executes.
type takenUp struct {
	application *testapplication.Application
	agent       *answerAgent
	commit      string
	running     protocol.Assign
}

func executingOne(t *testing.T, application *testapplication.Application) takenUp {
	t.Helper()
	_, commit := project(t, application)
	limitToOne(t, application, "builder")
	agent := connectAnswerAgent(t, application, "agent-1")
	agent.Capacity(3, 3, 0)
	run := requestRef(t, application, commit)
	return takenUp{application: application, agent: agent, commit: commit, running: agent.assigned(t, run)}
}

// requireItStillCounts requires that a second run of the limited project waits while another
// project's run is assigned to the agent, and that it follows the first one's end, which owner,
// the connection that holds it, reports once back answers it.
func (u takenUp) requireItStillCounts(t *testing.T, server *testapplication.Application, agent *testapplication.FakeAgent, back func() *testapplication.FakeAgent) {
	t.Helper()
	_, requestOther := secondProject(t, server)
	second := requestRef(t, server, u.commit)
	require.Never(t, func() bool {
		run, err := server.Runs.ByID(context.WithoutCancel(t.Context()), second)
		return err == nil && run.State != model.RunStateQueued
	}, 500*time.Millisecond, 20*time.Millisecond, "the project executes its one run")
	other := requestOther()
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, other, assign.Assignment)

	owner := back()
	exit := 0
	owner.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: u.running.Assignment, Fence: u.running.Fence, Digest: digestOfTests,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
	})
	finished := awaitRun(t, server, u.running.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	agent.Capacity(3, 2, assign.Seq)
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, second, assign.Assignment)
}

// A run the agent's new connection takes over counts for its project as before.
func TestARunKeptOverAReconnectCountsForItsProject(t *testing.T) {
	t.Parallel()
	executing := executingOne(t, onAgents(t))
	again := executing.application.DialAgent(t, testapplication.AgentDial{Key: executing.agent.keyOf})
	require.Len(t, again.Hello(executing.agent.hello).Assignments, 1)
	again.Capacity(3, 2, 0)

	executing.requireItStillCounts(t, executing.application, again, same(again))
}

// A run assigned anew because its image moved counts for its project as before.
func TestARunAssignedAgainForAMovedImageCountsForItsProject(t *testing.T) {
	t.Parallel()
	executing := executingOne(t, onAgents(t))
	executing.agent.Send(protocol.Stale{
		Type: protocol.TypeStale, Assignment: executing.running.Assignment, Fence: executing.running.Fence,
		Digests: map[string]string{firstImage: digestOfTests},
	})
	executing.agent.Read(protocol.TypeAssign, &executing.running)
	executing.agent.Capacity(3, 2, executing.running.Seq)

	executing.requireItStillCounts(t, executing.application, executing.agent.FakeAgent, same(executing.agent.FakeAgent))
}

// A restarted server takes the running runs from the record, and each counts for its project
// before its agent is back.
func TestARunTakenFromTheRecordAtAStartCountsForItsProject(t *testing.T) {
	t.Parallel()
	options := testapplication.LeadingOptions{
		URL: postgres.Database(t), Events: &testapplication.Events{}, Installation: uuid.New(),
		Execution: testapplication.ExecutionOptions{OnAgents: true, DataDirectory: t.TempDir()},
	}
	before := testapplication.NewLeading(t, options)
	executing := executingOne(t, before)
	before.Stop()
	options.Events = &testapplication.Events{}
	after := testapplication.NewLeading(t, options)
	other := connectAnswerAgent(t, after, "agent-2")
	other.Capacity(3, 3, 0)

	executing.requireItStillCounts(t, after, other.FakeAgent, func() *testapplication.FakeAgent {
		returned := after.DialAgent(t, testapplication.AgentDial{Key: executing.agent.keyOf})
		holding := executing.agent.hello
		holding.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + executing.running.Assignment.String() + `","fence":1}`)}
		returned.Hello(holding)
		return returned
	})
}

// The assignments a resume reads again count for their projects.
func TestARunReadAgainAtAResumeCountsForItsProject(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: testapplication.ExecutionOptions{OnAgents: true},
	})
	executing := executingOne(t, application)
	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)

	executing.requireItStillCounts(t, application, executing.agent.FakeAgent, same(executing.agent.FakeAgent))
}

// A failed read of the assignments, whichever of them, is ErrRecordUnread.
func TestAFailedReadOfTheAssignmentsIsNeverPassedOver(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	refusing := application.NewRefusingRuns(t)
	dispatch, err := service.NewAgentDispatch(&service.AgentDispatchOptions{
		AgentHub: application.Agents, RunService: refusing.Service, Logs: application.Execution.Logs, Emitter: application.Events,
		Registerer: prometheus.NewRegistry(), Stages: application.Execution.Executions, CacheWriters: application.Keys,
	})
	require.NoError(t, err)

	for passing := range int64(3) { // the adoption, the running runs, the held units
		refusing.Pass.Store(passing)
		refusing.Break.Store(true)
		require.ErrorIs(t, errors.Join(dispatch.Reconcile(t.Context(), t.Context())...), service.ErrRecordUnread, "passing %d", passing)
		require.ErrorIs(t, errors.Join(dispatch.Resumed(t.Context())...), service.ErrRecordUnread, "passing %d", passing)
		refusing.Break.Store(false)
	}
}
