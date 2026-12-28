package service

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// newWalk is a dispatch whose one agent has the free slots, and whose writes stay in flight for as
// long as the test looks. reached hears of each write: a test waits for it before it ends, so that the
// write is past its look at the leadership.
func newWalk(t *testing.T, free int) (dispatch *AgentDispatch, agent *dispatchedAgent, reached <-chan struct{}) {
	t.Helper()
	dispatch, agent = newDispatchOf(t, &recordingConnection{})
	agent.runs, agent.free = 8, free
	dispatch.hub.pool = newAgentPool(nil, time.Hour)
	dispatch.ctx, dispatch.emitter = t.Context(), wideevent.EmitterFunc(func(*wideevent.Event) {})
	writes, over := make(chan struct{}, 8), make(chan struct{})
	t.Cleanup(func() { close(over) })
	dispatch.takeRun = func(context.Context, uuid.UUID, AgentTake) (*model.Run, error) {
		writes <- struct{}{}
		<-over
		runtime.Goexit()
		panic("unreachable")
	}
	return dispatch, agent, writes
}

// addAgent connects another agent that takes the projects, every one when none is named.
func addAgent(dispatch *AgentDispatch, like *dispatchedAgent, free int, projects ...string) *dispatchedAgent {
	added := &dispatchedAgent{
		scope: model.NewAgentScope(nil, model.AgentProjects(projects)), key: uuid.New(), connection: like.connection,
		delivered: deliveries{}, opened: true, runs: 8, free: free,
	}
	dispatch.agents[added.key] = added
	return added
}

func freshLook(blocking ...string) *idle { return &idle{blocking: blocking, since: time.Now()} }

// later makes a table's look when its case runs: a parallel case may start long after the table.
func later(blocking ...string) func() *idle {
	return func() *idle { return freshLook(blocking...) }
}

func lookOf(made func() *idle) *idle {
	if made == nil {
		return nil
	}
	return made()
}

func waitingFor(project string, yields bool) waitingRun {
	return waitingRun{run: uuid.New(), project: uuid.New(), projectName: project, yields: yields, offered: time.Now()}
}

// walk gives the runs to the agents on the look, and answers how many it gave out once their writes
// began.
func walk(dispatch *AgentDispatch, reached <-chan struct{}, look *idle, runs ...waitingRun) int {
	dispatch.mutex.Lock()
	for _, run := range runs {
		dispatch.queue.add(run)
	}
	dispatch.idle = look
	taken := dispatch.assignGranted(nil)
	dispatch.idle = nil
	dispatch.mutex.Unlock()
	for range taken {
		<-reached
	}
	return taken
}

// A run that goes last is given out only in a walk with a look that finds nothing on its way
// of a project the agent takes (B174): none without a look, as after a failed call of the source,
// none on an old one, none while other work of such a project is on its way, whether that waits for
// its image, is still looked up in the cache, or is a part to come of a split run that runs.
func TestARunThatGoesLastNeedsAFreshLookThatFindsNothing(t *testing.T) {
	t.Parallel()
	for name, table := range map[string]struct {
		look     func() *idle
		projects []string // the agent's, every one when none
		taken    int
	}{
		"no look":                            {taken: 0},
		"nothing on its way":                 {look: later(), taken: 1},
		"work of its own project":            {look: later("p"), taken: 0},
		"work of another project it takes":   {look: later("other"), taken: 0},
		"work of a project it does not take": {look: later("other"), projects: []string{"p"}, taken: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, reached := newWalk(t, 1)
			agent.scope = model.NewAgentScope(nil, model.AgentProjects(table.projects))

			require.Equal(t, table.taken, walk(dispatch, reached, lookOf(table.look), waitingFor("p", true)))
		})
	}
}

// An agent that may not take the run that goes last does not stand in the way of one that may, also
// when it ranks higher.
func TestAnAgentThatMayNotTakeWorkThatGoesLastIsLeftOutBeforeRanking(t *testing.T) {
	t.Parallel()
	dispatch, open, reached := newWalk(t, 2)
	restricted := addAgent(dispatch, open, 1, "q")
	run := waitingFor("q", true)

	require.Equal(t, 1, walk(dispatch, reached, freshLook("p"), run))
	require.Equal(t, restricted.key, dispatch.writing[run.run].agent)
}

// Work that goes last and prepares others' work makes its agent no busier for the placing of an
// ordinary run.
func TestANeededPartThatGoesLastPushesNoOrdinaryRunAway(t *testing.T) {
	t.Parallel()
	dispatch, idler, reached := newWalk(t, 8)
	addAgent(dispatch, idler, 5)
	idler.pending++
	dispatch.writing[uuid.New()] = dispatched{agent: idler.key, session: idler.session, project: uuid.New(), prepares: true, yields: true}
	run := waitingFor("p", false)

	require.Equal(t, 1, walk(dispatch, reached, nil, run))
	require.Equal(t, idler.key, dispatch.writing[run.run].agent)
}

// looking is a dispatch with one free slot and a run that goes last waiting.
type looking struct {
	dispatch *AgentDispatch
	last     uuid.UUID
	reached  <-chan struct{}
	events   chan *wideevent.Event // what it reported
}

func lookingDispatch(t *testing.T, read func(context.Context) ([]string, error)) looking {
	t.Helper()
	dispatch, _, reached := newWalk(t, 1)
	events := make(chan *wideevent.Event, 16)
	dispatch.emitter = wideevent.EmitterFunc(func(event *wideevent.Event) { events <- event })
	dispatch.blockingProjects = read
	run := waitingFor("p", true)
	dispatch.queue.add(run)
	return looking{dispatch: dispatch, last: run.run, reached: reached, events: events}
}

func (d *AgentDispatch) givenOut(run uuid.UUID) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	_, written := d.writing[run]
	return written
}

// One look reads the record once, gives out what it lets and keeps nothing for a later walk.
func TestALookReadsOnceAndUsesWhatItReadOnce(t *testing.T) {
	t.Parallel()
	var reads int
	setup := lookingDispatch(t, func(context.Context) ([]string, error) { reads++; return nil, nil })
	dispatch, last, reached := setup.dispatch, setup.last, setup.reached

	dispatch.lookLast(t.Context())
	<-reached

	require.Equal(t, 1, reads)
	require.True(t, dispatch.givenOut(last))
	require.Nil(t, dispatch.idle)
	require.Empty(t, setup.events)

	dispatch.lookLast(t.Context())
	require.Equal(t, 1, reads, "nothing that goes last waits")
}

// A tick between an agent's report and the offer that follows it gives out no ordinary run, and no
// run that goes last past a waiting one: the free slot is the ordinary dispatch's, which offers the
// units first (B123, B174).
func TestATickGivesOutNoOrdinaryRun(t *testing.T) {
	t.Parallel()
	setup := lookingDispatch(t, func(context.Context) ([]string, error) { return nil, nil })
	dispatch := setup.dispatch
	ordinary := waitingFor("q", false)
	dispatch.queue.add(ordinary)

	dispatch.lookLast(t.Context())

	require.Empty(t, dispatch.writing)
	require.Len(t, dispatch.queue.waiting, 2)
	for _, agent := range dispatch.agents {
		require.Equal(t, 1, agent.freeSlots())
	}
}

// The walk of a look leaves to the ordinary dispatch only the agents that could take a waiting
// ordinary run: a run that goes last has the others, and passes none on these (B174).
func TestAnOrdinaryRunHoldsBackOnlyTheAgentsThatCouldTakeIt(t *testing.T) {
	t.Parallel()
	for name, table := range map[string]struct {
		ordinary string // the project of the ordinary run that waits
		taken    int
	}{
		"only the other agent could take it": {ordinary: "q", taken: 1},
		"both agents could take it":          {ordinary: "p", taken: 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, first, reached := newWalk(t, 1)
			first.scope = model.NewAgentScope(nil, model.AgentProjects([]string{"p"}))
			second := addAgent(dispatch, first, 1, "p", "q")
			if table.ordinary == "p" {
				second.scope = first.scope
			}
			dispatch.blockingProjects = func(context.Context) ([]string, error) { return nil, nil }
			last, ordinary := waitingFor("p", true), waitingFor(table.ordinary, false)
			dispatch.queue.add(last)
			dispatch.queue.add(ordinary)

			dispatch.lookLast(t.Context())

			require.Len(t, dispatch.writing, table.taken) // before the wait, which a missing write never ends
			for range table.taken {
				<-reached
			}
			require.Equal(t, table.taken == 1, dispatch.givenOut(last.run))
			require.Equal(t, 1, second.freeSlots())
			for _, waiting := range dispatch.queue.waiting {
				require.False(t, waiting.waitedForImage, "the walk notes nothing on a run it leaves")
			}
		})
	}
}

// What an ordinary run needs to start includes its project's place: the walk of a look gives no run
// of that project that goes last to an agent the ordinary run cannot take (B174).
func TestARunThatGoesLastUsesNoPlaceOfAWaitingRunsProject(t *testing.T) {
	t.Parallel()
	for name, another := range map[string]bool{
		"the agent is its own":                           false,
		"another ordinary run left the agent out before": true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// only the first agent takes the files of a part, so only it takes a run that follows one
			dispatch, first, _ := newWalk(t, 2)
			first.partFiles = true
			addAgent(dispatch, first, 1)
			dispatch.blockingProjects = func(context.Context) ([]string, error) { return nil, nil }
			last, ordinary := waitingFor("p", true), waitingFor("p", false)
			last.project, ordinary.follows = ordinary.project, true
			dispatch.queue.limits = map[uuid.UUID]int{ordinary.project: 1}
			dispatch.queue.add(last)
			dispatch.queue.add(ordinary)
			if another {
				before := waitingFor("q", false)
				before.follows, before.queuedAt = true, ordinary.queuedAt.Add(-time.Hour)
				dispatch.queue.add(before)
			}

			dispatch.lookLast(t.Context())

			require.Empty(t, dispatch.writing)
		})
	}
}

// What a walk of a look does under the mutex for the ordinary runs grows with them and with their
// agents, not with their product, nor with the runs that go last it gives out.
func TestTheWalkOfALookAsksOnceForEachOrdinaryRun(t *testing.T) {
	t.Parallel()
	const ordinary, agents = 50, 4
	dispatch, first, reached := newWalk(t, 1)
	first.scope = model.NewAgentScope(nil, model.AgentProjects([]string{"p"}))
	runs := []waitingRun{}
	for range agents - 1 {
		addAgent(dispatch, first, 1, "p")
	}
	for range agents {
		addAgent(dispatch, first, 1, "q")
		runs = append(runs, waitingFor("q", true))
	}
	project := uuid.New()
	for range ordinary {
		run := waitingFor("p", false)
		run.project = project
		runs = append(runs, run)
	}
	look := freshLook()

	require.Equal(t, agents, walk(dispatch, reached, look, runs...))

	require.LessOrEqual(t, look.questions, ordinary+agents)
}

// A look that fails, panics or was read in a leading period before gives out nothing that goes last.
func TestALookThatDoesNotCountGivesOutNothing(t *testing.T) {
	t.Parallel()
	for name, table := range map[string]struct {
		read     func(dispatch *AgentDispatch) ([]string, error)
		failures int
	}{
		"failed":   {read: func(*AgentDispatch) ([]string, error) { return nil, errors.New("the database is away") }, failures: 1},
		"panicked": {read: func(*AgentDispatch) ([]string, error) { panic("boom") }, failures: 1},
		"turned old": {read: func(*AgentDispatch) ([]string, error) {
			time.Sleep(idleFresh + 100*time.Millisecond) //nolint:forbidigo // only time turns a look old
			return nil, nil
		}},
		"of a period before": {read: func(dispatch *AgentDispatch) ([]string, error) {
			dispatch.mutex.Lock()
			defer dispatch.mutex.Unlock()
			dispatch.period++
			return nil, nil
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var dispatch *AgentDispatch
			setup := lookingDispatch(t, func(context.Context) ([]string, error) { return table.read(dispatch) })
			dispatch = setup.dispatch

			dispatch.lookLast(t.Context())

			require.False(t, dispatch.givenOut(setup.last))
			require.Len(t, setup.events, table.failures)
		})
	}
}

// A look that hangs, as during a failover of the database, holds back no other run.
func TestAHangingLookDelaysNoOtherRun(t *testing.T) {
	t.Parallel()
	reading, release := make(chan struct{}), make(chan struct{})
	setup := lookingDispatch(t, func(context.Context) ([]string, error) {
		close(reading)
		<-release
		return nil, errors.New("gone")
	})
	dispatch, last, reached := setup.dispatch, setup.last, setup.reached
	done := make(chan struct{})
	go func() { defer close(done); dispatch.lookLast(t.Context()) }()
	<-reading
	ordinary := waitingFor("p", false)

	require.Equal(t, 1, walk(dispatch, reached, nil, ordinary))
	require.True(t, dispatch.givenOut(ordinary.run))

	close(release)
	<-done
	require.False(t, dispatch.givenOut(last))
}

// An assignment the record refuses because other work came meanwhile leaves the run waiting: it is
// given out by a later look.
func TestARefusedAssignmentLeavesTheRunWaiting(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := newWalk(t, 1)
	run := waitingFor("p", true)
	dispatch.writing[run.run], dispatch.inflight[agent.key], agent.pending = run.writtenTo(agent), 1, 1

	result := dispatch.afterWrite(agent, run, dispatch.period, nil, model.ErrBlocked)

	require.Equal(t, assignBlocked, result.outcome)
	require.Empty(t, dispatch.writing)
	require.Len(t, dispatch.queue.waiting, 1)
	require.Equal(t, run.run, dispatch.queue.waiting[0].run)
	require.Zero(t, agent.pending)
}

// The server's own execution gives out a run that goes last only on a look, and behind every other
// waiting run.
func TestTheServerStartsARunThatGoesLastOnlyOnALook(t *testing.T) {
	t.Parallel()
	var started []uuid.UUID
	scheduler, err := NewScheduler(&SchedulerOptions{Slots: 2, Start: func(run uuid.UUID) { started = append(started, run) }})
	require.NoError(t, err)
	last, ordinary := waitingFor("p", true), waitingFor("p", false)

	scheduler.offer(last)
	scheduler.startLast(freshLook("p"))
	require.Empty(t, started)
	waits, period := scheduler.lastWaits()
	require.True(t, waits)
	scheduler.offer(ordinary)
	require.Equal(t, []uuid.UUID{ordinary.run}, started)

	scheduler.startLast(freshLook())
	require.Equal(t, []uuid.UUID{ordinary.run, last.run}, started)
	waits, _ = scheduler.lastWaits()
	require.False(t, waits)

	later := waitingFor("p", true)
	scheduler.Done(last.run)
	scheduler.offer(later)
	read := freshLook() // read before a pause, which it outlasts
	read.period = period
	scheduler.Pause(true)
	scheduler.Pause(false)
	scheduler.startLast(read)
	require.Len(t, started, 2)

	old := &idle{since: time.Now().Add(-idleFresh)}
	_, old.period = scheduler.lastWaits()
	scheduler.startLast(old)
	require.Len(t, started, 2, "read too long ago")
	scheduler.startLast(&idle{since: time.Now(), period: old.period})
	require.Len(t, started, 3)
}

// A walk asks once whether its look is fresh, when it begins: a look that turns old while the walk
// runs still gives out what it chose, and no run leaves the queue without an agent.
func TestALookThatTurnsOldInItsWalkLosesNoRun(t *testing.T) {
	t.Parallel()
	dispatch, _, reached := newWalk(t, 1)
	run := waitingFor("p", true)

	require.Equal(t, 1, walk(dispatch, reached, &idle{since: time.Now().Add(-idleFresh)}, run))
	require.True(t, dispatch.givenOut(run.run))
}

// A run that ended while its refused assignment was under way does not wait again.
func TestARunThatEndedDuringARefusedAssignmentIsNotPutBack(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := newWalk(t, 1)
	run := waitingFor("p", true)
	dispatch.writing[run.run], dispatch.inflight[agent.key], agent.pending = run.writtenTo(agent), 1, 1
	dispatch.ended[run.run] = true

	dispatch.afterWrite(agent, run, dispatch.period, nil, model.ErrBlocked)

	require.Empty(t, dispatch.queue.waiting)
}

// What a refused assignment leaves, the slot and the work that came, is walked at once.
func TestARefusalIsFollowedByAWalkForTheOtherRuns(t *testing.T) {
	t.Parallel()
	dispatch, _, reached := newWalk(t, 1)
	dispatch.metrics.assignments = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "assignments"}, []string{"outcome"})
	ordinary := waitingFor("p", false)
	dispatch.queue.add(ordinary)

	dispatch.settleWrite(wideevent.Begin(dispatch.emitter, "run.assign"), assignResult{outcome: assignBlocked, failure: nil})

	require.True(t, dispatch.givenOut(ordinary.run))
	<-reached
}

// A look of the server's own execution that a pause touched starts nothing: one that began before
// it, one begun in it that returns after the resume, and none is made while paused.
func TestAServerLookThatAPauseTouchedStartsNothing(t *testing.T) {
	t.Parallel()
	for name, table := range map[string]struct {
		paused       bool // at the look's begin
		during       func(scheduler *Scheduler)
		reads, began int
	}{
		"paused and resumed while it reads": {during: func(s *Scheduler) { s.Pause(true); s.Pause(false) }, reads: 1},
		"begun in the pause":                {paused: true, during: func(s *Scheduler) { s.Pause(false) }},
		"nothing paused it":                 {during: func(*Scheduler) {}, reads: 1, began: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var started []uuid.UUID
			scheduler, err := NewScheduler(&SchedulerOptions{Slots: 1, Start: func(run uuid.UUID) { started = append(started, run) }})
			require.NoError(t, err)
			scheduler.offer(waitingFor("p", true))
			scheduler.Pause(table.paused)
			reads := 0
			local := &localAgents{
				scheduler: scheduler, emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
				blockingProjects: func(context.Context) ([]string, error) {
					reads++
					table.during(scheduler)
					return nil, nil
				},
			}

			local.lookLast(t.Context())

			require.Equal(t, table.reads, reads)
			require.Len(t, started, table.began)
		})
	}
}

// A read begun in a pause, by a look asked before it, returns after the resume: it starts nothing.
func TestAServerReadThatOutlastsAResumeStartsNothing(t *testing.T) {
	t.Parallel()
	var started []uuid.UUID
	scheduler, err := NewScheduler(&SchedulerOptions{Slots: 1, Start: func(run uuid.UUID) { started = append(started, run) }})
	require.NoError(t, err)
	scheduler.offer(waitingFor("p", true))
	_, period := scheduler.lastWaits()
	scheduler.Pause(true)
	read := freshLook()
	_, inPause := scheduler.lastWaits()
	scheduler.Pause(false)

	for _, asked := range []uint64{period, inPause} {
		read.period = asked
		scheduler.startLast(read)
	}

	require.Empty(t, started)
}
