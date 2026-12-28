package service

import (
	"context"
	"errors"
	"runtime"
	"sync"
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

// Places a units call holds for work that goes last count as such work of their project: they cost
// it no turn among the other work.
func TestPlacesHeldForUnitsThatGoLastCountAsGoingLast(t *testing.T) {
	t.Parallel()
	dispatch, _ := newDispatchOf(t, &recordingConnection{})
	project := uuid.New()
	dispatch.offeredLast = map[uuid.UUID]int{project: 2}

	require.Equal(t, map[uuid.UUID]int{project: 2}, dispatch.yieldingByProject())
}

// waitingSource is a units source with nothing to hand out that records which runs it was asked
// about, or fails.
type waitingSource struct {
	UnitsSource
	asked  [][]uuid.UUID
	failed error
	// blocked, when set, runs before the answer.
	blocked func()
}

func (s *waitingSource) Waiting(_ context.Context, runs []uuid.UUID) ([]model.WaitingUnits, error) {
	s.asked = append(s.asked, runs)
	if s.blocked != nil {
		s.blocked()
	}
	return nil, s.failed
}

// The units of runs that go last are asked for after the others' and after the queued runs had
// their slots, only on a fresh look, and never after a failed call, whose released slots no work
// that goes last takes either (B174).
func TestUnitsThatGoLastAreAskedForBehindAllOtherWork(t *testing.T) {
	t.Parallel()
	other, last := uuid.New(), uuid.New()
	for name, table := range map[string]struct {
		look    func() *idle
		free    int
		queued  []bool // whether each queued run goes last, each queued two hours ago
		failed  error
		asked   [][]uuid.UUID
		written []bool // whether each queued run was given out
	}{
		"others first":                        {look: later(), free: 2, asked: [][]uuid.UUID{{other}, {last}}},
		"no look":                             {free: 2, asked: [][]uuid.UUID{{other}}},
		"work on its way":                     {look: later("p"), free: 2, asked: [][]uuid.UUID{{other}}},
		"a look turned old":                   {look: func() *idle { return &idle{since: time.Now().Add(-idleFresh)} }, free: 2, asked: [][]uuid.UUID{{other}}},
		"a refused call leaves last work out": {look: later(), free: 2, queued: []bool{true}, failed: model.ErrBlocked, asked: [][]uuid.UUID{{other}}, written: []bool{false}},
		"a queued run takes the slot first":   {look: later(), free: 1, queued: []bool{false}, asked: [][]uuid.UUID{{other}}, written: []bool{true}},
		"a failed call leaves last work out":  {look: later(), free: 2, queued: []bool{true}, failed: errors.New("gone"), asked: [][]uuid.UUID{{other}}, written: []bool{false}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, reached := newWalk(t, table.free)
			source := &waitingSource{failed: table.failed}
			dispatch.source, dispatch.attemptTimeout = source, time.Second
			queued := make([]waitingRun, len(table.queued))
			for index, yields := range table.queued {
				queued[index] = waitingFor("p", yields)
				queued[index].queuedAt = time.Now().Add(-2 * time.Hour)
				dispatch.queue.add(queued[index])
			}
			agent.pending, dispatch.inflight[agent.key], dispatch.offering[agent.key] = table.free, 1, &unitOffer{}

			dispatch.nextUnits(t.Context(), agent, unitSlots{
				free: table.free, runs: map[uuid.UUID]bool{other: true}, last: map[uuid.UUID]bool{last: true}, look: lookOf(table.look),
			})

			require.Equal(t, table.asked, source.asked)
			for index, written := range table.written {
				require.Equal(t, written, dispatch.givenOut(queued[index].run))
				if written {
					<-reached
				}
			}
		})
	}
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

// The units are offered before a queued run that goes last is given a slot.
func TestUnitsAreOfferedBeforeAQueuedRunThatGoesLast(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := newWalk(t, 1)
	asked, over := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(over) })
	dispatch.source = &waitingSource{blocked: func() { close(asked); <-over; runtime.Goexit() }}
	dispatch.attemptTimeout, dispatch.blockingProjects = time.Minute, func(context.Context) ([]string, error) { return nil, nil }
	dispatch.hub = hubHolding(agent)
	units := model.Run{ID: uuid.New(), ImageDigest: "sha256:known"}
	dispatch.unitRuns[units.ID] = units
	require.True(t, dispatch.mayTake(agent.key, units))
	run := waitingFor("p", true)
	dispatch.queue.add(run)

	dispatch.lookLast(t.Context())
	<-asked

	require.False(t, dispatch.givenOut(run.run))
}

// A units offer longer than the time between two looks does not starve the units that go last:
// the offer keeps the newest look for its end.
func TestAPendingOfferKeepsTheLook(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := newWalk(t, 1)
	dispatch.hub = hubHolding(agent)
	ordinary, last := model.Run{ID: uuid.New(), ImageDigest: "sha256:known"}, model.Run{ID: uuid.New(), ImageDigest: "sha256:known", Last: true}
	dispatch.unitRuns[ordinary.ID], dispatch.unitRuns[last.ID] = ordinary, last
	asked, release := make(chan []uuid.UUID, 8), make(chan struct{})
	var first sync.Once
	source := &waitingSource{}
	source.blocked = func() {
		asked <- source.asked[len(source.asked)-1]
		first.Do(func() { <-release })
	}
	dispatch.source, dispatch.attemptTimeout = source, time.Minute
	dispatch.blockingProjects = func(context.Context) ([]string, error) { return nil, nil }

	dispatch.mutex.Lock()
	dispatch.offerTo(agent) // without a look: the ordinary units only
	dispatch.mutex.Unlock()
	next := func() []uuid.UUID {
		select {
		case runs := <-asked:
			return runs
		case <-time.After(5 * time.Second): //nolint:forbidigo // without the second call the test would hang
			return nil
		}
	}
	require.Equal(t, []uuid.UUID{ordinary.ID}, next())
	dispatch.lookLast(t.Context())
	close(release)

	require.Equal(t, []uuid.UUID{ordinary.ID}, next())
	require.Equal(t, []uuid.UUID{last.ID}, next())
}

// What a project executes of the units that go last counts among them, where those are shared.
func TestUnitsThatGoLastCountWhatTheirProjectRunsOfThem(t *testing.T) {
	t.Parallel()
	busy, idler := uuid.New(), uuid.New()
	units := []model.WaitingUnits{
		{Project: busy, Units: 1, Since: lastStart},
		{Project: idler, Units: 1, Since: lastStart.Add(time.Minute)},
	}
	queue := turns{yielding: map[uuid.UUID]int{busy: 1}, unitsLast: true}

	shares, _ := queue.share(1, map[uuid.UUID]int{busy: 1}, units, func(*waitingRun) bool { return true })

	require.Equal(t, map[uuid.UUID]int{idler: 1}, shares)
}

// A look in the server's own execution that a pause outlasted starts nothing.
func TestAServerLookReadBeforeAPauseStartsNothing(t *testing.T) {
	t.Parallel()
	var started []uuid.UUID
	scheduler, err := NewScheduler(&SchedulerOptions{Slots: 1, Start: func(run uuid.UUID) { started = append(started, run) }})
	require.NoError(t, err)
	scheduler.offer(waitingFor("p", true))
	local := &localAgents{
		scheduler: scheduler, emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
		blockingProjects: func(context.Context) ([]string, error) {
			scheduler.Pause(true)
			scheduler.Pause(false)
			return nil, nil
		},
	}

	local.lookLast(t.Context())

	require.Empty(t, started)
}

// The slots of a call that asks for the units that go last are shared with what their projects run
// of them counted.
func TestTheSlotsOfUnitsThatGoLastAreSharedByWhatRunsOfThem(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := newWalk(t, 1)
	busy, idler := uuid.New(), uuid.New()
	dispatch.running[uuid.New()] = dispatched{agent: agent.key, project: busy, yields: true}
	slots := &unitSlots{agent: agent, yields: true, offered: map[uuid.UUID]int{}}

	quota := dispatch.splitSlots(slots, []model.WaitingUnits{
		{Project: busy, Units: 1, Since: lastStart},
		{Project: idler, Units: 1, Since: lastStart.Add(time.Minute)},
	})

	require.Equal(t, map[uuid.UUID]int{idler: 1}, quota)
}
