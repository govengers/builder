package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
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

// requireNoStart requires that exactly waiting runs wait in the scheduler and that none started. A
// run it was offered and may give a slot leaves the waiting in the same step, so once that many
// wait, a run that was to start has not: a run still on its way to the scheduler does not count yet.
func (a scheduledAgents) requireNoStart(t *testing.T, waiting int) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, queued := a.scheduler.Counts()
		return queued == waiting
	}, testapplication.AwaitDeadline, 5*time.Millisecond)
	select {
	case run := <-a.starts:
		t.Fatalf("run %s started", run)
	default:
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
	agents.requireNoStart(t, 1)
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
	agents.requireNoStart(t, 1)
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
	require.Eventually(t, func() bool {
		_, waiting := server.Execution.Dispatcher.Counts()
		return waiting == 1
	}, 10*time.Second, 5*time.Millisecond, "the project executes its one run")
	// The walk that gives the other project's run out passes the older second one over.
	other := requestOther()
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, other, assign.Assignment)
	agent.Capacity(3, 2, assign.Seq)
	agent.AwaitTaken() // and the walk of this report
	_, waiting := server.Execution.Dispatcher.Counts()
	require.Equal(t, 1, waiting, "the project executes its one run")
	require.Equal(t, model.RunStateQueued, mustRun(t, server, second).State)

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
	// a hub of its own that nothing runs: the application's is running, and a dispatch is given to a
	// hub before that
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy, AgentRecords: &scriptedRecords{}, AgentKeys: activeKeys{},
		ChangeFeed: quietFeed{}, Emitter: application.Events, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	dispatch, err := service.NewAgentDispatch(&service.AgentDispatchOptions{
		AgentHub: hub, RunService: refusing.Service, Logs: application.Execution.Logs, Emitter: application.Events,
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

// unrecovered is a dispatcher whose limits of the project builder were read and whose recovery of
// the split runs then failed, for good.
type unrecovered struct {
	application *testapplication.Application
	refusing    *testapplication.RefusingRuns
	agents      scheduledAgents
	changes     chan livewire.Change
	retry       func()
	commit      string
}

func withProjectLimit(t *testing.T, application *testapplication.Application, limit int) {
	t.Helper()
	_, err := application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"},
		api.UpdateProjectRequest{MaximumRunning: &limit}, nil)
	require.NoError(t, err)
}

// resyncFailing is how failResync lets the resynchronisation fail.
type resyncFailing struct {
	former, next, runs int
	// passing are the statements that succeed: 1 the limits, the read of the split runs due
	// fails; 0 the read of the limits fails.
	passing int64
	// atArm runs when the retry is armed, before the dispatcher does anything else.
	atArm func(scheduledAgents, []uuid.UUID)
}

// failResync starts a dispatcher on three slots with runs queued and a limit of former, of which
// it starts as many as that allows, and resynchronises with the limit set to next while a read
// fails for good.
func failResync(t *testing.T, failing resyncFailing) (unrecovered, []uuid.UUID) {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	withProjectLimit(t, application, failing.former)
	for range failing.runs {
		requestRef(t, application, commit)
	}
	fixture := unrecovered{
		application: application, refusing: application.NewRefusingRuns(t), agents: newScheduledAgents(t, 3),
		changes: make(chan livewire.Change), commit: commit,
	}
	afterFunc, armed := timers()
	resyncs := make(chan struct{})
	var started []uuid.UUID
	var once sync.Once
	dispatcher, _ := newDispatcher(t, application, dispatching{
		runs: fixture.refusing.Service, agents: fixture.agents, feed: scriptedFeed{resyncs: resyncs, changes: fixture.changes},
		afterFunc: func(after time.Duration, work func()) func() bool {
			if failing.atArm != nil {
				once.Do(func() { failing.atArm(fixture.agents, started) })
			}
			return afterFunc(after, work)
		},
	})
	runDispatcher(t, dispatcher)
	for range min(failing.former, failing.runs) {
		started = append(started, fixture.agents.started(t))
	}
	withProjectLimit(t, application, failing.next)
	fixture.refusing.Pass.Store(failing.passing)
	fixture.refusing.Break.Store(true)
	testapplication.Send(t, resyncs, struct{}{}, testapplication.AwaitDeadline, "resyncs")
	fixture.retry = testapplication.Receive(t, armed, testapplication.AwaitDeadline, "the failed read is tried again")
	fixture.awaitResyncs(t, 2) // the failing round goes on after its retry is armed
	return fixture, started
}

// awaitResyncs waits until that many resynchronisations ended.
func (fixture unrecovered) awaitResyncs(t *testing.T, ended int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(fixture.application.Events.Matching("name", "run.resync")) == ended },
		testapplication.AwaitDeadline, 5*time.Millisecond)
}

// changeLimit sets the project's limit and tells the dispatcher of the change.
func (fixture unrecovered) changeLimit(t *testing.T, limit int) {
	t.Helper()
	withProjectLimit(t, fixture.application, limit)
	fixture.refusing.Break.Store(false)
	testapplication.Send(t, fixture.changes, livewire.Change{Table: "projects", Operation: livewire.ChangeUpdate, ID: uuid.NewString()},
		testapplication.AwaitDeadline, "changes")
}

// A raised limit must not start a part that still waits for a split run which may have been
// cancelled: neither the resynchronisation whose recovery failed nor a later change of the project
// applies it. The recovery is tried again by itself, and then the limit holds (B138, B139).
func TestARaisedLimitWaitsForTheRecoveryOfTheSplitRuns(t *testing.T) {
	t.Parallel()
	fixture, _ := failResync(t, resyncFailing{former: 1, next: 2, runs: 3, passing: 1})
	fixture.agents.requireNoStart(t, 2)
	fixture.changeLimit(t, 3)
	fixture.application.Events.AwaitFields(t, map[string]string{"name": "run.limits", "outcome": "success"})
	fixture.agents.requireNoStart(t, 2)

	fixture.retry()

	fixture.agents.started(t)
	fixture.agents.started(t)
}

// A raise that arrives after the recovery acts at once.
func TestARaisedLimitActsOnceTheSplitRunsAreRecovered(t *testing.T) {
	t.Parallel()
	fixture, _ := failResync(t, resyncFailing{former: 1, next: 1, runs: 2, passing: 1})
	fixture.refusing.Break.Store(false)
	fixture.retry()
	fixture.awaitResyncs(t, 3) // the start's, the failed one, the retry's
	fixture.agents.requireNoStart(t, 1)

	fixture.changeLimit(t, 2)

	fixture.agents.started(t)
}

// A lowered limit that was read holds though the recovery of the split runs failed, from before
// the retry is armed.
func TestALoweredLimitHoldsThoughTheRecoveryFailed(t *testing.T) {
	t.Parallel()
	fixture, started := failResync(t, resyncFailing{
		former: 2, next: 1, runs: 3, passing: 1,
		atArm: func(agents scheduledAgents, started []uuid.UUID) { agents.scheduler.Done(started[0]) },
	})

	fixture.agents.requireNoStart(t, 1)
	fixture.agents.scheduler.Done(started[1])

	fixture.agents.started(t)
}

// A resynchronisation whose read of the limits failed recovered nothing: a raise heard before the
// retry waits for it, though an earlier recovery succeeded.
func TestARaisedLimitWaitsThoughOnlyTheReadOfTheLimitsFailed(t *testing.T) {
	t.Parallel()
	fixture, _ := failResync(t, resyncFailing{former: 1, next: 1, runs: 2})

	fixture.changeLimit(t, 2)
	fixture.application.Events.AwaitFields(t, map[string]string{"name": "run.limits", "outcome": "success"})
	fixture.agents.requireNoStart(t, 1)
	fixture.retry()

	fixture.agents.started(t)
}
