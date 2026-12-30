package service_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// The projects of a test of the fair queue: the one of project() and the one of secondProject().
const (
	projectA = "builder"
	projectB = "other"
	// digestOfTests is the digest the fake agent reports for both images.
	digestOfTests = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
)

// queueUnderTest is an executor as the fair queue's tests see it (B139). It starts closed: no run
// starts before open.
type queueUnderTest interface {
	offer(project string) uuid.UUID
	open()
	started() uuid.UUID // the next run that starts
	finish(run uuid.UUID)
	limit(project string, maximum int) // 0 removes it
	counts() (executing, waiting int)
	taken() // returns once what was told the executor is dealt with and what waits was looked at
}

// executors are both implementations of the order (turns), each with the given slots.
var executors = map[string]func(t *testing.T, slots int) queueUnderTest{"server": serverQueue, "agent": agentQueue}

type schedulerQueue struct {
	t         *testing.T
	scheduler *service.Scheduler
	starts    chan uuid.UUID
	projects  map[string]uuid.UUID
	limits    map[uuid.UUID]int
	// held are the offers made before open, which makes them youngest first: the order is the
	// runs', not the offers', as after a restart.
	held   []func()
	queued time.Time
	opened bool
}

func serverQueue(t *testing.T, slots int) queueUnderTest {
	t.Helper()
	starts := make(chan uuid.UUID, 64)
	scheduler, err := service.NewScheduler(&service.SchedulerOptions{Slots: slots, Start: func(run uuid.UUID) { starts <- run }})
	require.NoError(t, err)
	scheduler.Hold(true)
	return &schedulerQueue{
		t: t, scheduler: scheduler, starts: starts, limits: map[uuid.UUID]int{}, queued: time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC),
		projects: map[string]uuid.UUID{projectA: uuid.New(), projectB: uuid.New()},
	}
}

func (q *schedulerQueue) offer(project string) uuid.UUID {
	q.queued = q.queued.Add(time.Second)
	run, id, queued := uuid.New(), q.projects[project], q.queued
	offer := func() { q.scheduler.Offer(run, id, queued) }
	if q.opened {
		offer()
	} else {
		q.held = append(q.held, offer)
	}
	return run
}

func (q *schedulerQueue) open() {
	for _, offer := range slices.Backward(q.held) {
		offer()
	}
	q.opened = true
	q.scheduler.Hold(false)
}

func (q *schedulerQueue) started() uuid.UUID {
	q.t.Helper()
	select {
	case run := <-q.starts:
		return run
	case <-time.After(10 * time.Second):
		q.t.Fatal("no run started")
		return uuid.Nil
	}
}

func (q *schedulerQueue) finish(run uuid.UUID) { q.scheduler.Done(run) }

func (q *schedulerQueue) limit(project string, maximum int) {
	q.limits[q.projects[project]] = maximum
	limits := map[uuid.UUID]int{}
	for id, limit := range q.limits {
		if limit > 0 {
			limits[id] = limit
		}
	}
	q.scheduler.Limit(limits)
}

func (q *schedulerQueue) counts() (executing, waiting int) { return q.scheduler.Counts() }

func (*schedulerQueue) taken() {} // the scheduler decides inside each call

type dispatchQueue struct {
	t           *testing.T
	application *testapplication.Application
	agent       *answerAgent
	slots       int
	seen        int64
	assigned    map[uuid.UUID]protocol.Assign
	projects    map[string]uuid.UUID
	requests    map[string]func() uuid.UUID
	commit      string // on the origin of projectA
	otherCommit string // on the origin of projectB
}

func agentQueue(t *testing.T, slots int) queueUnderTest {
	t.Helper()
	application := onAgents(t)
	first, commit := project(t, application)
	second, otherCommit := seededSecondProject(t, application)
	requestSecond := func() uuid.UUID { return requestOther(t, application, otherCommit) }
	agent := connectAnswerAgent(t, application, "agent-1")
	agent.Send(protocol.Pool{Type: protocol.TypePool, Generation: agent.welcome.PoolGeneration, Projects: []protocol.PoolProject{
		{Project: first, Digests: map[string]string{firstImage: digestOfTests}},
		{Project: second, Digests: map[string]string{secondImage: digestOfTests}},
	}})
	require.Eventually(t, func() bool {
		return application.Agents.PoolDigest(agent.key, first, firstImage) != "" && application.Agents.PoolDigest(agent.key, second, secondImage) != ""
	}, 5*time.Second, 10*time.Millisecond)
	return &dispatchQueue{
		t: t, application: application, agent: agent, slots: slots, commit: commit, otherCommit: otherCommit, assigned: map[uuid.UUID]protocol.Assign{},
		projects: map[string]uuid.UUID{projectA: first, projectB: second},
		requests: map[string]func() uuid.UUID{projectA: func() uuid.UUID { return requestRef(t, application, commit) }, projectB: requestSecond},
	}
}

// offer requests a run and waits until the dispatch has it, waiting or assigned.
func (q *dispatchQueue) offer(project string) uuid.UUID {
	q.t.Helper()
	executing, waiting := q.counts()
	run := q.requests[project]()
	require.Eventually(q.t, func() bool {
		nowExecuting, nowWaiting := q.counts()
		return nowExecuting+nowWaiting > executing+waiting
	}, 10*time.Second, 5*time.Millisecond)
	return run
}

func (q *dispatchQueue) capacity() {
	q.agent.Capacity(q.slots, q.slots-len(q.assigned), q.seen)
}

func (q *dispatchQueue) open() { q.capacity() }

func (q *dispatchQueue) taken() {
	q.t.Helper()
	q.capacity() // a report of the slots has the waiting runs looked at
	q.agent.AwaitTaken()
}

func (q *dispatchQueue) started() uuid.UUID {
	q.t.Helper()
	var assign protocol.Assign
	q.agent.Read(protocol.TypeAssign, &assign)
	q.assigned[assign.Assignment], q.seen = assign, assign.Seq
	q.capacity()
	return assign.Assignment
}

func (q *dispatchQueue) finish(run uuid.UUID) {
	q.t.Helper()
	assign, found := q.assigned[run]
	require.True(q.t, found)
	delete(q.assigned, run)
	exit := 0
	q.agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Digest: digestOfTests,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
	})
	q.capacity()
}

func (q *dispatchQueue) limit(project string, maximum int) {
	q.t.Helper()
	change := api.UpdateProjectRequest{MaximumRunning: &maximum}
	if maximum == 0 {
		change = api.UpdateProjectRequest{ClearMaximumRunning: true}
	}
	_, err := q.application.Client(q.t, testapplication.AdminKey).UpdateProject(q.t.Context(), apiclient.UpdateProjectParameters{Name: project}, change, nil)
	require.NoError(q.t, err)
	require.Eventually(q.t, func() bool { return q.application.Execution.Dispatcher.LimitOf(q.projects[project]) == maximum },
		10*time.Second, 5*time.Millisecond)
}

func (q *dispatchQueue) counts() (executing, waiting int) {
	return q.application.Execution.Dispatcher.Counts()
}

// forBothExecutors runs a test of the fair queue on the server's scheduler and the agents'
// dispatch.
func forBothExecutors(t *testing.T, slots int, test func(t *testing.T, queue queueUnderTest)) {
	t.Helper()
	for name, executor := range executors {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, executor(t, slots))
		})
	}
}

// requireCounts waits for the runs executing and waiting to settle at the counts, and requires
// them still once the executor looked again: nothing else starts.
func requireCounts(t *testing.T, queue queueUnderTest, executing, waiting int) {
	t.Helper()
	settled := func() bool {
		nowExecuting, nowWaiting := queue.counts()
		return nowExecuting == executing && nowWaiting == waiting
	}
	require.Eventually(t, settled, 10*time.Second, 5*time.Millisecond)
	queue.taken()
	executingThen, waitingThen := queue.counts()
	require.Equal(t, [2]int{executing, waiting}, [2]int{executingThen, waitingThen}, "executing and waiting")
}

// One project fills every slot and has more waiting: another project's run gets the next free one.
func TestAnotherProjectsRunGetsTheNextFreeSlot(t *testing.T) {
	t.Parallel()
	forBothExecutors(t, 3, func(t *testing.T, queue queueUnderTest) {
		queue.open()
		var running []uuid.UUID
		for range 3 {
			queue.offer(projectA)
			running = append(running, queue.started())
		}
		waiting := []uuid.UUID{queue.offer(projectA), queue.offer(projectA)}
		other := queue.offer(projectB)

		queue.finish(running[1])
		require.Equal(t, other, queue.started(), "before the older runs of the project that fills the slots")
		queue.finish(running[0])
		require.Equal(t, waiting[0], queue.started(), "inside a project the oldest first")
		requireCounts(t, queue, 3, 1)
	})
}

// A project at its limit is passed over and its runs keep their place; the free slots are the
// other projects' at once.
func TestAProjectAtItsLimitLeavesTheOtherSlotsToOthers(t *testing.T) {
	t.Parallel()
	forBothExecutors(t, 6, func(t *testing.T, queue queueUnderTest) {
		queue.open()
		queue.limit(projectA, 4)
		var running []uuid.UUID
		for range 4 {
			queue.offer(projectA)
			running = append(running, queue.started())
		}
		fifth := queue.offer(projectA)
		for range 2 {
			other := queue.offer(projectB)
			require.Equal(t, other, queue.started())
		}
		requireCounts(t, queue, 6, 1)
		queue.finish(running[0])
		require.Equal(t, fifth, queue.started())
	})
}

// A limit raised while runs wait starts them at once; a limit lowered stops nothing and holds back
// what comes next; a limit removed starts everything that fits.
func TestAChangedLimitActsAtOnce(t *testing.T) {
	t.Parallel()
	forBothExecutors(t, 4, func(t *testing.T, queue queueUnderTest) {
		queue.open()
		queue.limit(projectA, 1)
		queue.offer(projectA)
		first := queue.started()
		second, third, fourth := queue.offer(projectA), queue.offer(projectA), queue.offer(projectA)
		requireCounts(t, queue, 1, 3)

		queue.limit(projectA, 2)
		require.Equal(t, second, queue.started())
		queue.limit(projectA, 1)
		queue.finish(first)
		requireCounts(t, queue, 1, 2)
		queue.finish(second)
		require.Equal(t, third, queue.started())

		queue.limit(projectA, 0)
		require.Equal(t, fourth, queue.started())
	})
}

// Runs that all wait at once, as behind the hold after a start or a pause, start in their turns,
// in whatever order they were offered.
func TestWaitingRunsStartInTheirTurns(t *testing.T) {
	t.Parallel()
	forBothExecutors(t, 2, func(t *testing.T, queue queueUnderTest) {
		older, younger, youngest := queue.offer(projectA), queue.offer(projectA), queue.offer(projectB)
		queue.open()
		require.ElementsMatch(t, []uuid.UUID{older, youngest}, []uuid.UUID{queue.started(), queue.started()},
			"one slot to each project, not both to the older runs' one")
		queue.finish(older)
		require.Equal(t, younger, queue.started())
	})
}

// A run that was cancelled or replaced before its assignment was written never executed: it
// does not count for its project, and the next run gets the turn at once.
func TestARunThatEndedBeforeItsAssignmentGivesItsTurnBack(t *testing.T) {
	t.Parallel()
	queue := agentQueue(t, 2).(*dispatchQueue)
	queue.limit(projectA, 1)
	ended, next := queue.offer(projectA), queue.offer(projectA)
	// Cancelled in the record alone, so the walk still picks the run and its write conflicts.
	_, err := queue.application.Runs.Cancel(asAdmin(t, queue.application), ended)
	require.NoError(t, err)

	queue.open()

	require.Equal(t, next, queue.started())
}
