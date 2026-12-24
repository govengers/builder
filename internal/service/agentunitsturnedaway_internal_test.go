package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// gatedPlanner holds back the calls of the planner it wraps: holder's Next until proceed, taker's
// until holder reserved its place, and the Waiting of the agent that may take only other's units
// until taker's units are committed.
type gatedPlanner struct {
	UnitsSource
	holder, taker              uuid.UUID
	other                      uuid.UUID
	reserved, proceed, written chan struct{}
}

func (s *gatedPlanner) Waiting(ctx context.Context, runs []uuid.UUID) ([]model.WaitingUnits, error) {
	if len(runs) == 1 && runs[0] == s.other {
		<-s.written
	}
	return s.UnitsSource.Waiting(ctx, runs)
}

func (s *gatedPlanner) Next(
	ctx context.Context, agent uuid.UUID, may map[uuid.UUID]bool, quota map[uuid.UUID]int,
	create func(context.Context, NewAssignment) (model.Assignment, error),
) error {
	switch agent {
	case s.holder:
		close(s.reserved)
		<-s.proceed
	case s.taker:
		<-s.reserved
		defer close(s.written)
	}
	return s.UnitsSource.Next(ctx, agent, may, quota, create)
}

// ReturnedPlace is what AssertAReturnedPlaceReachesTheTurnedAway runs against: Planner over the
// record with First's and Second's one unit each, two units runs of one project, the keys of three
// agents, the record's write of an assignment and its count of assigned units.
type ReturnedPlace struct {
	Planner       UnitsSource
	First, Second model.Run
	Keys          [3]uuid.UUID
	Create        func(context.Context, model.Assignment) (*model.Assignment, error)
	Assigned      func() int
}

// AssertAReturnedPlaceReachesTheTurnedAway runs three agents, of the keys in that order, against
// the planner for a project with a maximum of two: the holder and the taker are made for the first
// run's unit, the third for the second's. The taker takes the first's, the third is turned away at
// the maximum, the holder gives its place back with nothing to take: the third gets the second's
// unit without another event.
func AssertAReturnedPlaceReachesTheTurnedAway(t *testing.T, against ReturnedPlace) {
	t.Helper()
	dispatch, placeholder, _ := servingDispatch(t, &recordingConnection{})
	delete(dispatch.agents, placeholder.key)
	dispatch.attemptTimeout = 10 * time.Second
	connect := func(key uuid.UUID, run model.Run) *dispatchedAgent {
		agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: key, session: uuid.New(), connection: &recordingConnection{}, delivered: deliveries{}, opened: true, runs: 1, free: 1}
		dispatch.agents[key] = agent
		dispatch.hub.pool.report(key, protocol.Pool{Projects: []protocol.PoolProject{{Project: run.ProjectID, Digests: map[string]string{run.Image: run.ImageDigest}}}})
		return agent
	}
	holder, third, taker := connect(against.Keys[0], against.First), connect(against.Keys[1], against.Second), connect(against.Keys[2], against.First)
	dispatch.unitRuns[against.First.ID], dispatch.unitRuns[against.Second.ID] = against.First, against.Second
	dispatch.queue.limits = map[uuid.UUID]int{against.First.ProjectID: 2}
	gated := &gatedPlanner{against.Planner, holder.key, taker.key, against.Second.ID, make(chan struct{}), make(chan struct{}), make(chan struct{})}
	dispatch.source, dispatch.createAssignment = gated, against.Create
	settles := func(done func() bool) {
		t.Helper()
		require.Eventually(t, func() bool {
			dispatch.mutex.Lock()
			defer dispatch.mutex.Unlock()
			return done()
		}, 10*time.Second, time.Millisecond)
	}

	dispatch.assign()
	settles(func() bool { return len(dispatch.offering) == 1 && dispatch.offering[holder.key] != nil })
	require.Equal(t, 1, against.Assigned(), "the taker's unit; the third was turned away")
	dispatch.counted(taker.key, 0, protocol.CapacityReport{Runs: 1, Free: 0, SeenSeq: 1})
	settles(func() bool { return len(dispatch.offering) == 1 && dispatch.offering[holder.key] != nil })
	require.True(t, dispatch.mayTake(third.key, against.Second), "the third is free and may take the second's unit")
	close(gated.proceed)
	settles(func() bool { return len(dispatch.offering) == 0 })

	require.Equal(t, 2, against.Assigned(), "no unit waits beside the third's free slot")
	require.Empty(t, dispatch.offered)
}

// Two agents give their places back at once, unused: the agent turned away for them is asked
// again, the calls end and nothing stays offered.
func TestPlacesGivenBackAtOnceAreOfferedAndTheOffersEnd(t *testing.T) {
	t.Parallel()
	for repetition := range 100 {
		placesGivenBackAtOnce(t, repetition)
		if t.Failed() {
			return
		}
	}
}

// bothEmptyHanded is a source of waiting units none of which a call gets: the first two calls stay
// until release.
type bothEmptyHanded struct {
	UnitsSource
	project uuid.UUID
	held    chan struct{}
	release chan struct{}
	mutex   *sync.Mutex
	asked   map[uuid.UUID]int
}

func (s bothEmptyHanded) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	return []model.WaitingUnits{{Project: s.project, Units: 3}}, nil
}

func (s bothEmptyHanded) Next(
	_ context.Context, agent uuid.UUID, _ map[uuid.UUID]bool, _ map[uuid.UUID]int,
	_ func(context.Context, NewAssignment) (model.Assignment, error),
) error {
	s.mutex.Lock()
	s.asked[agent]++
	first := len(s.asked) <= 2 && s.asked[agent] == 1
	s.mutex.Unlock()
	if first {
		s.held <- struct{}{}
		<-s.release
	}
	return nil
}

func placesGivenBackAtOnce(t *testing.T, repetition int) {
	t.Helper()
	dispatch, first, _ := servingDispatch(t, &recordingConnection{})
	connect := func() *dispatchedAgent {
		agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), connection: &recordingConnection{}, delivered: deliveries{}, opened: true}
		dispatch.agents[agent.key] = agent
		dispatch.hub.pool.report(agent.key, knownPool())
		return agent
	}
	second, third := connect(), connect()
	first.runs, first.free, second.runs, second.free, third.runs, third.free = 1, 1, 1, 1, 1, 1
	run := unitsRunOn(first)
	dispatch.unitRuns[run.ID] = run
	dispatch.queue.limits = map[uuid.UUID]int{run.ProjectID: 2}
	source := bothEmptyHanded{
		project: run.ProjectID, held: make(chan struct{}, 2), release: make(chan struct{}), mutex: &sync.Mutex{}, asked: map[uuid.UUID]int{},
	}
	dispatch.source = source
	offer := func(agents ...*dispatchedAgent) {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		for _, agent := range agents {
			dispatch.offerTo(agent)
		}
	}
	ends := func(done func() bool) bool {
		return assert.Eventually(t, func() bool {
			dispatch.mutex.Lock()
			defer dispatch.mutex.Unlock()
			return done()
		}, 10*time.Second, time.Millisecond, "repetition %d", repetition)
	}

	offer(first, second)
	for range 2 {
		select {
		case <-source.held:
		case <-time.After(10 * time.Second):
			require.Fail(t, "both places are held", "repetition %d", repetition)
		}
	}
	offer(third)
	if !ends(func() bool { return dispatch.offering[third.key] == nil }) {
		return
	}
	close(source.release) // both at once
	if !ends(func() bool { return len(dispatch.offering) == 0 }) {
		return
	}
	source.mutex.Lock()
	defer source.mutex.Unlock()
	require.Equal(t, 1, source.asked[third.key], "repetition %d: asked once a place came back", repetition)
	require.Equal(t, 1, source.asked[first.key], "repetition %d: never turned away, never offered", repetition)
	require.Equal(t, 1, source.asked[second.key], "repetition %d: never turned away, never offered", repetition)
	require.Empty(t, dispatch.offered, "repetition %d", repetition)
}

// What a limit turned away is forgotten with the agent's connection and at a resume.
func TestADisconnectAndAResumeForgetWhoALimitTurnedAway(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	project, other := uuid.New(), uuid.New()
	dispatch.turnedAway = map[uuid.UUID]map[uuid.UUID]bool{project: {agent.key: true, other: true}}

	dispatch.Disconnected(agent.key, agent.generation)

	require.Equal(t, map[uuid.UUID]bool{other: true}, dispatch.turnedAway[project])

	dispatch.heldUnits = func(context.Context) ([]model.Assignment, error) { return nil, errors.New("unread") }
	require.NotEmpty(t, dispatch.Resumed(t.Context()))

	require.Empty(t, dispatch.turnedAway)
}

// Two agents with slots beside the places they hold are each turned away while the other holds
// some. Their calls get nothing, or fail: one offer each ends the chain, without an event.
func TestCallsThatGetNoUnitDoNotOfferEachOtherForEver(t *testing.T) {
	t.Parallel()
	for name, failure := range map[string]error{"they get nothing": nil, "they fail": errors.New("the insert failed")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for repetition := range 100 {
				callsThatGetNoUnit(t, failure, repetition)
				if t.Failed() {
					return
				}
			}
		})
	}
}

// stepped is a source whose calls get nothing, each ending, with failure, when the test says so.
type stepped struct {
	UnitsSource
	project uuid.UUID
	failure error
	calls   chan steppedCall
}

type steppedCall struct {
	agent uuid.UUID
	end   chan struct{}
}

func (s stepped) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	return []model.WaitingUnits{{Project: s.project, Units: 10}}, nil
}

func (s stepped) Next(
	_ context.Context, agent uuid.UUID, _ map[uuid.UUID]bool, _ map[uuid.UUID]int,
	_ func(context.Context, NewAssignment) (model.Assignment, error),
) error {
	call := steppedCall{agent: agent, end: make(chan struct{})}
	s.calls <- call
	<-call.end
	return s.failure
}

func callsThatGetNoUnit(t *testing.T, failure error, repetition int) {
	t.Helper()
	dispatch, placeholder, _ := servingDispatch(t, &recordingConnection{})
	delete(dispatch.agents, placeholder.key)
	connect := func(slots int) *dispatchedAgent {
		agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), connection: &recordingConnection{}, delivered: deliveries{}, opened: true, runs: slots, free: slots}
		dispatch.agents[agent.key] = agent
		dispatch.hub.pool.report(agent.key, knownPool())
		return agent
	}
	early, first, second := connect(2), connect(3), connect(3)
	run := unitsRunOn(first)
	dispatch.unitRuns[run.ID] = run
	dispatch.queue.limits = map[uuid.UUID]int{run.ProjectID: 4}
	source := stepped{project: run.ProjectID, failure: failure, calls: make(chan steppedCall, 64)}
	dispatch.source = source
	defer dispatch.Pause(true) // a retry armed by a failed call offers nobody later

	var held []steppedCall
	// settle takes the calls that started until every call that runs is held by the test.
	settle := func() bool {
		return assert.Eventually(t, func() bool {
			for len(source.calls) > 0 {
				held = append(held, <-source.calls)
			}
			dispatch.mutex.Lock()
			defer dispatch.mutex.Unlock()
			return len(dispatch.offering) == len(held)
		}, 10*time.Second, 100*time.Microsecond, "repetition %d", repetition)
	}
	offer := func(agent *dispatchedAgent) {
		dispatch.mutex.Lock()
		dispatch.offerTo(agent)
		dispatch.mutex.Unlock()
		settle()
	}
	end := func() bool {
		call := held[0]
		held = held[1:]
		dispatch.mutex.Lock()
		running := dispatch.offering[call.agent]
		dispatch.mutex.Unlock()
		close(call.end)
		return assert.Eventually(t, func() bool {
			dispatch.mutex.Lock()
			defer dispatch.mutex.Unlock()
			return dispatch.offering[call.agent] != running
		}, 10*time.Second, 100*time.Microsecond, "repetition %d", repetition) && settle()
	}

	offer(early)
	offer(first)
	if !end() { // the early agent's call: done for good
		return
	}
	offer(second)

	ended := 0
	for ; len(held) > 0 && ended < 10; ended++ {
		if !end() {
			return
		}
	}
	require.Empty(t, held, "repetition %d: the calls end without an event", repetition)
	require.LessOrEqual(t, ended, 5, "repetition %d: one offer anew per agent", repetition)
	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.Empty(t, dispatch.offered, "repetition %d", repetition)
}
