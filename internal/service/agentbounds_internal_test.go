package service

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// closedConnection is a connection that notes the codes it was closed with; its close lasts until
// blocked is closed.
type closedConnection struct {
	recordingConnection
	blocked chan struct{}
	panics  bool
	mutex   sync.Mutex
	codes   []int
}

func (c *closedConnection) Close(code int, _ string) {
	if c.panics {
		panic("close")
	}
	if c.blocked != nil {
		<-c.blocked
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.codes = append(c.codes, code)
}

func (c *closedConnection) closedWith() []int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return slices.Clone(c.codes)
}

type firedDeadline struct {
	delay   time.Duration
	work    func()
	stopped bool
}

// recordedPromise is the record's promised grace and every write of it.
type recordedPromise struct {
	mutex   sync.Mutex
	grace   time.Duration
	written []time.Duration
	failure error
}

func (p *recordedPromise) PromisedGrace(context.Context) (time.Duration, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.grace, nil
}

func (p *recordedPromise) RaisePromisedGrace(ctx context.Context, grace time.Duration) error {
	kept, _ := p.PromisedGrace(ctx)
	return p.SetPromisedGrace(ctx, max(kept, grace))
}

func (p *recordedPromise) SetPromisedGrace(_ context.Context, grace time.Duration) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.failure != nil {
		return p.failure
	}
	p.grace = grace
	p.written = append(p.written, grace)
	return nil
}

func (p *recordedPromise) writes() []time.Duration {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return slices.Clone(p.written)
}

// boundsDispatch is a dispatch under a grace of 150 s whose deadlines the test fires, with one
// agent's current connection; its record holds one unit of another, absent agent.
func boundsDispatch(t *testing.T, standbys bool) (*AgentDispatch, uuid.UUID, *[]*firedDeadline) {
	t.Helper()
	dispatch, _, _ := servingDispatch(t, &recordingConnection{})
	dispatch.hub.grace, dispatch.hub.standbys = 150*time.Second, standbys
	dispatch.hub.checking, dispatch.hub.checked = map[uuid.UUID]bool{}, make(chan struct{}, 1)
	armed := &[]*firedDeadline{}
	dispatch.afterFunc = func(delay time.Duration, work func()) func() bool {
		deadline := &firedDeadline{delay: delay, work: work}
		*armed = append(*armed, deadline)
		return func() bool {
			deadline.stopped = true
			return true
		}
	}
	absent := uuid.New()
	held := model.Assignment{ID: uuid.New(), Run: uuid.New(), Agent: absent, Fence: 1, Kind: model.AssignmentKindUnit, State: model.AssignmentStateAssigned}
	dispatch.settleStop = func() bool { return true }
	dispatch.heldUnits = func(context.Context) ([]model.Assignment, error) { return []model.Assignment{held}, nil }
	dispatch.runningRuns = func(context.Context) ([]model.Run, error) { return nil, nil }
	dispatch.endedSince = func(context.Context, time.Time) ([]model.Run, error) { return nil, nil }
	dispatch.endedUnitsSince = func(context.Context, time.Time) ([]model.Assignment, error) { return nil, nil }
	return dispatch, absent, armed
}

// graceDelay is the delay the agent's armed grace was armed with.
func graceDelay(t *testing.T, dispatch *AgentDispatch, armed *[]*firedDeadline, key uuid.UUID) time.Duration {
	t.Helper()
	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	before := len(*armed)
	registered := dispatch.graces[key]
	require.NotNil(t, registered, "a grace is armed")
	for index := before - 1; index >= 0; index-- {
		if !(*armed)[index].stopped && (*armed)[index].delay >= time.Minute && (*armed)[index].delay < 10*time.Minute {
			return (*armed)[index].delay
		}
	}
	require.Fail(t, "no grace's timer")
	return 0
}

// With standbys a grace ends the grace plus 45 s after the acquisition, however late the record was
// read, and a connection that ends right after gets no shorter one (B85).
func TestTheGracesCountFromTheAcquisitionWithStandbys(t *testing.T) {
	t.Parallel()
	for name, bound := range map[string]struct {
		standbys bool
		delay    time.Duration
	}{"with standbys": {true, 165 * time.Second}, "without": {false, 150 * time.Second}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, acquire := range []func(*AgentDispatch){
				func(dispatch *AgentDispatch) { require.Empty(t, dispatch.Reconcile(t.Context(), t.Context())) },
				func(dispatch *AgentDispatch) { dispatch.Resumed(t.Context()) },
			} {
				dispatch, absent, armed := boundsDispatch(t, bound.standbys)
				dispatch.acquisitionTime = func() time.Time { return time.Now().Add(-30 * time.Second) }

				acquire(dispatch)

				require.InDelta(t, bound.delay, graceDelay(t, dispatch, armed, absent), float64(2*time.Second))
				dispatch.mutex.Lock()
				dispatch.armGrace(absent)
				dispatch.mutex.Unlock()
				require.InDelta(t, bound.delay, graceDelay(t, dispatch, armed, absent), float64(2*time.Second), "a connection that ends right after")
			}
		})
	}
}

// takenOverRun is a record's running run on an agent, without held units.
func takenOverRun(agent uuid.UUID) model.Run {
	started := time.Now()
	return model.Run{ID: uuid.New(), AgentID: &agent, State: model.RunStateRunning, StartedAt: &started}
}

// While the record holds work, a promise larger than this leader's grace stands, standbys kept or
// switched off: no write lowers it and every grace is the promised one, also for an agent whose
// connection this leader saw, since its welcome may never have arrived, and also after a pause
// whose resume finds no work (B85).
func TestThePromisedGraceStandsWhileWorkIsHeld(t *testing.T) {
	t.Parallel()
	for name, standbys := range map[string]bool{"a smaller grace": true, "standbys switched off": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			record := &recordedPromise{grace: 300 * time.Second}
			dispatch, absent, armed := boundsDispatch(t, standbys)
			dispatch.promises = record
			endOfConnection := func() {
				dispatch.mutex.Lock()
				defer dispatch.mutex.Unlock()
				dispatch.armGrace(absent)
			}

			require.Empty(t, dispatch.Reconcile(t.Context(), t.Context()))
			require.InDelta(t, 345*time.Second, graceDelay(t, dispatch, armed, absent), float64(2*time.Second), "the former leader's fence is 270 s")

			require.NoError(t, dispatch.promiseGrace(t.Context()))
			endOfConnection()
			require.InDelta(t, 345*time.Second, graceDelay(t, dispatch, armed, absent), float64(2*time.Second), "a connection that ended")

			dispatch.heldUnits = func(context.Context) ([]model.Assignment, error) { return nil, nil }
			dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return nil, model.ErrNotFound }
			dispatch.Pause(true)
			dispatch.Resumed(t.Context())
			dispatch.acquisition = time.Now().Add(-time.Hour)
			endOfConnection()
			require.InDelta(t, 300*time.Second, graceDelay(t, dispatch, armed, absent), float64(2*time.Second), "a resume lowers nothing")
			require.Empty(t, record.writes())
		})
	}
}

// An acquisition that finds no unfinished assignment lets the promise fall to this leader's own
// grace, none without standbys; held units and a running run of an agent each hold it, and a
// failed write leaves it (B85).
func TestThePromisedGraceFallsAtAnAcquisitionWithoutWork(t *testing.T) {
	t.Parallel()
	for name, bound := range map[string]struct {
		standbys bool
		running  bool
		units    bool
		failure  error
		writes   []time.Duration
		grace    time.Duration
	}{
		"no work":                             {standbys: true, writes: []time.Duration{150 * time.Second}, grace: 150 * time.Second},
		"no work, without":                    {writes: []time.Duration{0}, grace: 150 * time.Second},
		"a running run":                       {standbys: true, running: true, grace: 300 * time.Second},
		"a units run between its assignments": {standbys: true, running: true, units: true, writes: []time.Duration{150 * time.Second}, grace: 150 * time.Second},
		"a write that fails holds":            {standbys: true, failure: errors.New("no database"), grace: 300 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			record := &recordedPromise{grace: 300 * time.Second, failure: bound.failure}
			dispatch, absent, _ := boundsDispatch(t, bound.standbys)
			dispatch.promises = record
			dispatch.heldUnits = func(context.Context) ([]model.Assignment, error) { return nil, nil }
			if bound.running {
				run := takenOverRun(absent)
				if bound.units {
					run.Recipe.Units = &model.Units{}
				}
				dispatch.runningRuns = func(context.Context) ([]model.Run, error) { return []model.Run{run}, nil }
			}

			failures := dispatch.Reconcile(t.Context(), t.Context())

			if bound.failure == nil {
				require.Empty(t, failures)
			} else {
				require.ErrorIs(t, errors.Join(failures...), bound.failure)
				require.NotErrorIs(t, errors.Join(failures...), ErrRecordUnread, "the start goes on")
			}
			require.Equal(t, bound.writes, record.writes())
			require.Equal(t, bound.grace, dispatch.grace())
		})
	}
}

// The grace of an agent taken over with a running run ends at the acquisition's bound, not a whole
// grace after a record read late (B85).
func TestARunTakenOverIsBoundedFromTheAcquisition(t *testing.T) {
	t.Parallel()
	for name, bound := range map[string]struct {
		standbys bool
		delay    time.Duration
	}{"with standbys": {true, 95 * time.Second}, "without": {false, 150 * time.Second}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, _, armed := boundsDispatch(t, bound.standbys)
			runner := uuid.New()
			dispatch.runningRuns = func(context.Context) ([]model.Run, error) { return []model.Run{takenOverRun(runner)}, nil }
			dispatch.acquisitionTime = func() time.Time { return time.Now().Add(-100 * time.Second) }

			require.Empty(t, dispatch.Reconcile(t.Context(), t.Context()))

			require.InDelta(t, bound.delay, graceDelay(t, dispatch, armed, runner), float64(2*time.Second))
		})
	}
}

// The record holds a larger grace before a welcome tells a fence of it; a write that fails welcomes
// nobody (B85).
func TestTheGraceIsKeptBeforeAWelcomeTellsAFenceOfIt(t *testing.T) {
	t.Parallel()
	record := &recordedPromise{failure: errors.New("no database")}
	dispatch, absent, _ := boundsDispatch(t, true)
	dispatch.promises = record

	_, err := dispatch.Connected(t.Context(), absent, 1, model.AgentConnection{}, &recordingConnection{})
	require.ErrorContains(t, err, "no database")
	require.NotContains(t, dispatch.agents, absent)

	record.failure = nil
	require.NoError(t, dispatch.promiseGrace(t.Context()))
	require.NoError(t, dispatch.promiseGrace(t.Context()))
	require.Equal(t, []time.Duration{150 * time.Second}, record.writes(), "written once")

	alone, _, _ := boundsDispatch(t, false)
	alone.promises = &recordedPromise{failure: errors.New("never written")}
	require.NoError(t, alone.promiseGrace(t.Context()), "without standbys no fence is told")
}

// pausedHub is a hub with standbys and the given agents' connections, whose dismissal the test
// fires.
func pausedHub(standbys bool, connections ...*closedConnection) (*AgentHub, *[]*firedDeadline) {
	armed := &[]*firedDeadline{}
	hub := &AgentHub{standbys: standbys, current: map[uuid.UUID]*agentLink{}}
	hub.afterFunc = func(delay time.Duration, work func()) func() bool {
		deadline := &firedDeadline{delay: delay, work: work}
		*armed = append(*armed, deadline)
		return func() bool {
			deadline.stopped = true
			return true
		}
	}
	for _, connection := range connections {
		hub.current[uuid.New()] = &agentLink{connection: connection}
	}
	return hub, armed
}

// A leader with standbys that is paused for 20 s closes its agents' sockets with 4503, counted from
// the first pause until it leads again; a resume that fails ends nothing (B85).
func TestAPausedLeaderWithStandbysLetsItsAgentsGoAfter20Seconds(t *testing.T) {
	t.Parallel()
	connection := &closedConnection{}
	hub, armed := pausedHub(true, connection)
	var letGo [][]int // what the agent had been told at each call
	hub.OnDismissal(func() func() {
		return func() { letGo = append(letGo, connection.closedWith()) }
	})

	hub.Paused()
	dispatch, _, _ := boundsDispatch(t, true)
	dispatch.hub = hub
	dispatch.paused = true
	dispatch.Pause(false) // a resume whose leadership is lost before it is confirmed
	hub.Paused()

	require.Len(t, *armed, 1)
	require.Equal(t, 20*time.Second, (*armed)[0].delay)
	require.False(t, (*armed)[0].stopped)
	require.Empty(t, connection.closedWith())
	require.Empty(t, letGo)
	(*armed)[0].work()
	require.Equal(t, []int{protocol.CloseNotLeader}, connection.closedWith())
	require.Equal(t, [][]int{{protocol.CloseNotLeader}}, letGo, "everything else goes at the same deadline, after the agents")
	(*armed)[0].work()
	require.Len(t, letGo, 1)

	kept := &closedConnection{}
	leading, timers := pausedHub(true, kept)
	leading.Paused()
	leading.Restored()
	require.True(t, (*timers)[0].stopped)
	(*timers)[0].work() // one that fired as it was stopped
	require.Empty(t, kept.closedWith())
	leading.Paused()
	(*timers)[0].work() // and one that comes after the next pause armed another
	require.Empty(t, kept.closedWith(), "the second pause has its own 20 s")
	(*timers)[1].work()
	require.Equal(t, []int{protocol.CloseNotLeader}, kept.closedWith())
	leading.Paused()
	require.Len(t, *timers, 3, "a withdrawal after a dismissal that ran is bounded again")

	alone, none := pausedHub(false, &closedConnection{})
	alone.Paused()
	require.Empty(t, *none)
}

// One connection whose close blocks holds back no other agent's (B85).
func TestABlockedCloseHoldsBackNoOtherAgents(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	connections := []*closedConnection{{blocked: release}, {}, {}, {}}
	hub, armed := pausedHub(true, connections...)
	hub.Paused()

	done := make(chan struct{})
	go func() {
		defer close(done)
		(*armed)[0].work()
	}()

	assert.Eventually(t, func() bool {
		return len(connections[1].closedWith())+len(connections[2].closedWith())+len(connections[3].closedWith()) == 3
	}, 5*time.Second, 5*time.Millisecond)
	close(release)
	<-done
}

// A close that panics ends neither the process nor the others' closing (CON-001).
func TestAPanickingCloseIsContained(t *testing.T) {
	t.Parallel()
	other := &closedConnection{}
	hub, armed := pausedHub(true, &closedConnection{panics: true}, other)
	hub.Paused()

	(*armed)[0].work()

	require.Equal(t, []int{protocol.CloseNotLeader}, other.closedWith())
}

// The pause's check and the snapshot of what goes are one step, and an agent's close that blocks
// holds back nothing else (B162).
func TestTheDismissalTakesWhatIsOpenAtOnceAndWaitsForNoBlockedClose(t *testing.T) {
	t.Parallel()
	blocked := make(chan struct{})
	connection := &closedConnection{blocked: blocked}
	hub, armed := pausedHub(true, connection)
	resumed, reset := make(chan struct{}), make(chan struct{})
	hub.OnDismissal(func() func() {
		go func() {
			defer close(resumed)
			hub.Restored()
		}()
		select {
		case <-resumed:
			t.Error("a resume came between the pause's check and the snapshot")
		case <-time.After(100 * time.Millisecond): //nolint:forbidigo // that nothing happens has no event
		}
		return func() { close(reset) }
	})
	hub.Paused()
	dismissed := make(chan struct{})
	go func() {
		defer close(dismissed)
		(*armed)[0].work()
	}()
	select {
	case <-reset:
	case <-time.After(10 * time.Second): //nolint:forbidigo // the test's bound
		t.Error("the blocked close holds back the reset")
	}
	close(blocked)
	<-dismissed
	<-resumed
}

// With standbys nothing that lets an agent forget goes out while the server has not confirmed that
// it leads (B162): `settled` waits for the pause's end.
func TestAPausedLeaderWithStandbysKeepsItsSettledUntilItLeads(t *testing.T) {
	t.Parallel()
	for _, standbys := range []bool{true, false} {
		connection := make(sentFrames, 4)
		dispatch, agent, _ := servingDispatch(t, connection)
		dispatch.hub.standbys = standbys
		run := uuid.New()
		held := dispatched{agent: agent.key, fence: 1}
		dispatch.settling[run] = held
		dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
			return &model.Run{ID: run, State: model.RunStateCancelled}, nil
		}
		dispatch.Pause(true)
		dispatch.settle(t.Context(), run, held, endRead{run: &model.Run{ID: run, State: model.RunStateCancelled}, end: endedForGood})
		if !standbys {
			require.Len(t, connection, 1, "without standbys as before")
			continue
		}
		require.Empty(t, connection)
		require.True(t, dispatch.unconfirmedSince(dispatch.pausesSoFar()), "nor does a welcome go out")
		dispatch.Pause(false)
		select {
		case frame := <-connection:
			require.Equal(t, run, frame.(protocol.Settled).Assignment)
		case <-time.After(10 * time.Second): //nolint:forbidigo // bounds a wait for the frame
			t.Fatal("no settled after the pause")
		}
		require.False(t, dispatch.unconfirmedSince(dispatch.pausesSoFar()))
	}
}

// sentFrames is a connection whose frames a test may wait for.
type sentFrames chan any

func (c sentFrames) Send(frame any) error { c <- frame; return nil }
func (sentFrames) Close(int, string)      {}

// pausingPromise is a record that the leadership pauses over while a welcome writes to it.
type pausingPromise struct {
	*recordedPromise
	pause func()
}

func (p pausingPromise) RaisePromisedGrace(ctx context.Context, grace time.Duration) error {
	p.pause()
	return p.recordedPromise.RaisePromisedGrace(ctx, grace)
}

// closedWith is a connection that says what it was closed with.
type closedWith struct {
	recordingConnection
	code int
}

func (c *closedWith) Close(code int, _ string) { c.code = code }

// A welcome names what the agent may forget, so one whose read a pause overtook is not sent: the
// agent dials again (B162).
func TestAWelcomeThatAPauseOvertookIsRefused(t *testing.T) {
	t.Parallel()
	dispatch, absent, _ := boundsDispatch(t, true)
	dispatch.promises = pausingPromise{recordedPromise: &recordedPromise{}, pause: func() { dispatch.Pause(true) }}
	dispatch.runningOfAgent = func(context.Context, uuid.UUID) ([]model.Run, error) { return nil, nil }
	dispatch.heldUnitsOf = func(context.Context, uuid.UUID) ([]model.Assignment, error) { return nil, nil }
	connection := &closedWith{}
	hub := &AgentHub{observer: dispatch}

	_, err := hub.welcome(t.Context(), absent, 1, model.AgentConnection{}, connection)

	require.ErrorIs(t, err, errNotConfirmed)
	require.Equal(t, protocol.CloseTryAgain, connection.code)
}
