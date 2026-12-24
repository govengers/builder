package runs_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testwait"
	"github.com/govengers/builder/internal/units"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// executions is an Executor whose executions end when the test says, or with their context.
type executions struct {
	mutex   sync.Mutex
	started map[runs.Pair]chan struct{}
	ends    map[runs.Pair]chan protocol.Outcome
	calls   []runs.Pair
	ages    map[runs.Pair]int64 // AssignedSeconds as each execution got it
	stopped []runs.Pair
	// failRemovals are the removals that leave something before one succeeds.
	failRemovals atomic.Int32
	// results, when set, are every execution's unit results (B123).
	results json.RawMessage
	// moved are the pairs whose image moved (B83): their executions end at once with these digests.
	moved map[runs.Pair]map[string]string
}

func newExecutions() *executions {
	return &executions{started: map[runs.Pair]chan struct{}{}, ends: map[runs.Pair]chan protocol.Outcome{}, ages: map[runs.Pair]int64{}}
}

func (e *executions) channels(key runs.Pair) (chan struct{}, chan protocol.Outcome) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	if _, found := e.ends[key]; !found {
		e.started[key] = make(chan struct{})
		e.ends[key] = make(chan protocol.Outcome, 1)
	}
	return e.started[key], e.ends[key]
}

func (e *executions) ageOf(key runs.Pair) int64 {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return e.ages[key]
}

func (e *executions) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	key := runs.Pair{Assignment: assign.Assignment, Fence: assign.Fence}
	e.mutex.Lock()
	e.calls = append(e.calls, key)
	e.ages[key] = assign.AssignedSeconds
	e.mutex.Unlock()
	begun, end := e.channels(key)
	if digests := e.moved[key]; digests != nil {
		close(begun)
		return runs.Execution{
			Outcome: protocol.Outcome{Verdict: "errored", Summary: "the image moved"}, Stale: digests,
			Release: func(context.Context) (runs.Release, error) {
				return runs.Release{Sandbox: "sandbox-" + assign.Assignment.String()}, nil
			},
		}
	}
	started(time.Now())
	close(begun)
	release := func(context.Context) (runs.Release, error) {
		if e.failRemovals.Add(-1) >= 0 {
			return runs.Release{}, errors.New("the network is still in use")
		}
		return runs.Release{Sandbox: "sandbox-" + assign.Assignment.String()}, nil
	}
	select {
	case outcome := <-end:
		e.mutex.Lock()
		results := e.results
		e.mutex.Unlock()
		return runs.Execution{Outcome: outcome, Digest: "sha256:aaa", LogBytes: 12, Stages: json.RawMessage(`{}`), Load: json.RawMessage(`{"neighbours":1}`), UnitResults: results, Release: release}
	case <-ctx.Done():
		e.mutex.Lock()
		e.stopped = append(e.stopped, key)
		e.mutex.Unlock()
		return runs.Execution{Outcome: protocol.Outcome{Verdict: "errored", Summary: "stopped"}, Release: release}
	}
}

// end ends an execution green.
func (e *executions) end(key runs.Pair) {
	begun, end := e.channels(key)
	<-begun
	end <- protocol.Outcome{Verdict: "green", ExitCode: new(0)}
}

func (e *executions) callsOf() []runs.Pair {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return append([]runs.Pair(nil), e.calls...)
}

// store is a Store in memory. failOutcomes are the outcome writes that fail before one succeeds;
// a non-nil hold blocks every outcome write until it is closed.
type store struct {
	mutex        sync.Mutex
	outcomes     map[runs.Pair]protocol.Held
	results      map[uuid.UUID]protocol.UnitResults // one per assignment, as units.json is
	writes       []string                           // the kinds of the durable writes, in order
	released     map[runs.Pair]protocol.Released
	failOutcomes atomic.Int32
	hold         chan struct{}
	holdRemovals chan struct{}
}

func newStore() *store {
	return &store{outcomes: map[runs.Pair]protocol.Held{}, results: map[uuid.UUID]protocol.UnitResults{}, released: map[runs.Pair]protocol.Released{}}
}

func (s *store) WriteOutcome(held protocol.Held) error {
	if s.hold != nil {
		<-s.hold
	}
	if s.failOutcomes.Add(-1) >= 0 {
		return errors.New("the disk is full")
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.outcomes[runs.Pair{Assignment: held.Assignment, Fence: held.Fence}] = held
	s.writes = append(s.writes, "outcome")
	return nil
}

func (s *store) RemoveOutcome(key runs.Pair) error {
	if s.holdRemovals != nil {
		<-s.holdRemovals
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.outcomes, key)
	if results, found := s.results[key.Assignment]; found && results.Fence == key.Fence {
		delete(s.results, key.Assignment)
	}
	return nil
}

func (s *store) WriteUnitResults(results protocol.UnitResults) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.results[results.Assignment] = results
	s.writes = append(s.writes, "results")
	return nil
}

// writesInOrder answers the kinds of the store's durable writes, in order.
func (s *store) writesInOrder() []string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Clone(s.writes)
}

func (s *store) UnitResults(key runs.Pair) (protocol.UnitResults, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	results, found := s.results[key.Assignment]
	if !found {
		return protocol.UnitResults{}, os.ErrNotExist
	}
	return results, nil
}

func (s *store) Outcomes() ([]protocol.Held, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Collect(maps.Values(s.outcomes)), nil
}

func (s *store) WriteReleased(released protocol.Released) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.released[runs.Pair{Assignment: released.Assignment, Fence: released.Fence}] = released
	return nil
}

func (s *store) RemoveReleased(key runs.Pair) error {
	if s.holdRemovals != nil {
		<-s.holdRemovals
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.released, key)
	return nil
}

func (s *store) Releases() ([]protocol.Released, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Collect(maps.Values(s.released)), nil
}

func (s *store) hasReleased(run uuid.UUID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.ContainsFunc(slices.Collect(maps.Keys(s.released)), func(key runs.Pair) bool { return key.Assignment == run })
}

func (s *store) hasOutcome(run uuid.UUID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.ContainsFunc(slices.Collect(maps.Keys(s.outcomes)), func(key runs.Pair) bool { return key.Assignment == run })
}

// wire is the frames the machine sent; connected says whether a connection delivers.
// generation is the welcome's of the connection that delivers: a frame of another is refused, as
// the socket refuses it. A frame that hold matches waits in send until release is closed.
type wire struct {
	mutex      sync.Mutex
	frames     []any
	connected  bool
	generation int64
	hold       func(frame any) bool
	holding    chan struct{}
	release    chan struct{}
}

func (w *wire) welcomed(generation int64) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.generation = generation
}

func (w *wire) connect(connected bool) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.connected = connected
}

func (w *wire) send(generation int64, frame any) error {
	w.mutex.Lock()
	hold := w.hold != nil && w.hold(frame)
	if hold {
		w.hold = nil
	}
	w.mutex.Unlock()
	if hold {
		close(w.holding)
		<-w.release
	}
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if !w.connected {
		return errors.New("no connection")
	}
	if generation != w.generation {
		return errors.New("another generation")
	}
	w.frames = append(w.frames, frame)
	return nil
}

func (w *wire) sent() []any {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return append([]any(nil), w.frames...)
}

// await waits for a frame that match says is the one.
func (w *wire) await(t *testing.T, match func(frame any) bool) any {
	t.Helper()
	var found any
	require.Eventually(t, func() bool {
		for _, frame := range w.sent() {
			if match(frame) {
				found = frame
				return true
			}
		}
		return false
	}, 5*time.Second, 5*time.Millisecond)
	return found
}

func finishedOf(run uuid.UUID) func(any) bool {
	return func(frame any) bool { f, ok := frame.(protocol.Finished); return ok && f.Assignment == run }
}

func acceptedOf(assignment uuid.UUID) func(any) bool {
	return func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeAccepted && e.Assignment == assignment
	}
}

func releasedOf(run uuid.UUID) func(any) bool {
	return func(frame any) bool { r, ok := frame.(protocol.Released); return ok && r.Assignment == run }
}

func count(frames []any, match func(any) bool) int {
	matched := 0
	for _, frame := range frames {
		if match(frame) {
			matched++
		}
	}
	return matched
}

// capacityAfter waits for the first capacity report written after the frame match takes: the
// machine queues it after that frame, and its writer sends it a moment later.
func capacityAfter(t *testing.T, sent *wire, match func(frame any) bool) protocol.CapacityReport {
	t.Helper()
	var found protocol.CapacityReport
	require.Eventually(t, func() bool {
		seen := false
		for _, frame := range sent.sent() {
			if capacity, ok := frame.(protocol.CapacityReport); ok && seen {
				found = capacity
				return true
			}
			seen = seen || match(frame)
		}
		return false
	}, 5*time.Second, 5*time.Millisecond, "a capacity report after the frame")
	return found
}

// lastCapacity is the last capacity sent.
func lastCapacity(frames []any) protocol.CapacityReport {
	var last protocol.CapacityReport
	for _, frame := range frames {
		if capacity, ok := frame.(protocol.CapacityReport); ok {
			last = capacity
		}
	}
	return last
}

type machine struct {
	*runs.Machine
	executions *executions
	store      *store
	wire       *wire
}

func newMachine(t *testing.T, slots int, kept *store) *machine {
	t.Helper()
	return newMachineWith(t, slots, kept, func(*runs.Options) {})
}

// newMachineWith is newMachine with its options changed by change.
func newMachineWith(t *testing.T, slots int, kept *store, change func(options *runs.Options)) *machine {
	t.Helper()
	if kept == nil {
		kept = newStore()
	}
	built := &machine{executions: newExecutions(), store: kept, wire: &wire{connected: true}}
	options := runs.Options{
		Runs: slots, Executor: built.executions, Store: kept, Send: built.wire.send, Emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
		Backoff: 20 * time.Millisecond, LogBytes: func(runs.Pair) int64 { return 33 },
	}
	change(&options)
	created, err := runs.New(options)
	require.NoError(t, err)
	built.Machine = created
	t.Cleanup(func() {
		created.Fence() // stops what still runs
		created.Close()
		created.Wait()
	})
	return built
}

// welcome welcomes the machine on a connection of generation.
func (m *machine) welcome(generation int64) {
	m.wire.welcomed(generation)
	m.Welcomed(protocol.Welcome{Type: protocol.TypeWelcome, Generation: generation})
}

func assignFrame(t *testing.T, run uuid.UUID, fence, seq int64) []byte {
	t.Helper()
	data, err := json.Marshal(protocol.Assign{Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: run, Fence: fence, Seq: seq, Project: uuid.New(), Command: []string{"true"}})
	require.NoError(t, err)
	return data
}

func settledFrame(t *testing.T, run uuid.UUID, fence int64) []byte {
	t.Helper()
	data, err := json.Marshal(protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: fence, State: "finished"})
	require.NoError(t, err)
	return data
}

// An assignment runs through accepted, started and finished, its outcome kept before finished goes,
// then its sandbox's release frees the slot (B83, B84, B86).
func TestAnAssignmentRunsToItsRelease(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeStarted
	})
	require.True(t, agent.Holding())
	// The capacity that acknowledges the assign (its sequence 1) is queued after the start it allows.
	require.Eventually(t, func() bool { return lastCapacity(agent.wire.sent()).SeenSeq == 1 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, 1, lastCapacity(agent.wire.sent()).Free, "its slot taken")

	agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
	agent.wire.await(t, releasedOf(run))
	frames := agent.wire.sent()
	require.True(t, agent.store.hasOutcome(run), "kept until settled")
	finished := agent.wire.await(t, finishedOf(run)).(protocol.Finished)
	require.Equal(t, "green", finished.Outcome.Verdict)
	require.Equal(t, "sha256:aaa", finished.Digest)
	require.Equal(t, 2, capacityAfter(t, agent.wire, releasedOf(run)).Free, "the release frees the slot")
	require.False(t, agent.Holding())
	require.Less(t, indexOf(frames, finishedOf(run)), indexOf(frames, releasedOf(run)), "finished before released")

	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	require.Eventually(t, func() bool { return !agent.store.hasOutcome(run) }, 5*time.Second, 5*time.Millisecond,
		"a settled pair keeps no outcome")
}

func indexOf(frames []any, match func(any) bool) int {
	for index, frame := range frames {
		if match(frame) {
			return index
		}
	}
	return -1
}

// An assign of a pair the agent knows starts nothing: active, it goes on; reported, finished goes
// again; a lower fence is dropped (B83).
func TestAKnownPairStartsNothing(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 1)))
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeStarted
	})
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 2)))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 3)))
	agent.executions.end(runs.Pair{Assignment: run, Fence: 2})
	agent.wire.await(t, releasedOf(run))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 4)))
	require.Eventually(t, func() bool { return count(agent.wire.sent(), finishedOf(run)) == 2 }, 5*time.Second, 5*time.Millisecond,
		"a reported pair's finished goes again")
	require.Equal(t, []runs.Pair{{Assignment: run, Fence: 2}}, agent.executions.callsOf(), "one execution")
}

// A higher fence while the older one executes stops the older and runs the new one (B83).
func TestAHigherFenceStopsTheOlderPair(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeStarted
	})
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 2)))
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeStarted && e.Fence == 2
	})
	require.Equal(t, []runs.Pair{{Assignment: run, Fence: 1}, {Assignment: run, Fence: 2}}, agent.executions.callsOf())
	require.Zero(t, count(agent.wire.sent(), func(frame any) bool { f, ok := frame.(protocol.Finished); return ok && f.Fence == 1 }),
		"the stopped pair reports nothing")
}

// A settled active pair stops, reports nothing and releases its sandbox; its tombstone starts
// nothing again (B83, B86).
func TestASettledActivePairStops(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeStarted
	})
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	agent.wire.await(t, releasedOf(run))
	require.Zero(t, count(agent.wire.sent(), finishedOf(run)))
	require.Equal(t, 1, capacityAfter(t, agent.wire, releasedOf(run)).Free)
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 2)))
	time.Sleep(50 * time.Millisecond)
	require.Len(t, agent.executions.callsOf(), 1, "the tombstone runs it never again")
}

// An assign that finds no free slot waits in received until one frees; the capacity names the
// highest sequence processed (B84).
func TestAnAssignWithoutAFreeSlotWaits(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	first, second := uuid.New(), uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, first, 1, 1)))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, second, 1, 2)))
	// The capacity that acknowledges the second assign goes after the starts it allows: none. A
	// start is its accepted, queued under the machine's lock; the executor is called later, on a
	// goroutine of its own, so its calls say nothing about the order.
	require.Eventually(t, func() bool { return lastCapacity(agent.wire.sent()).SeenSeq == 2 }, 5*time.Second, 5*time.Millisecond)
	sent := agent.wire.sent()
	require.Equal(t, 1, count(sent, acceptedOf(first)), "the first starts")
	require.Zero(t, count(sent, acceptedOf(second)), "the second waits")
	require.Equal(t, 0, lastCapacity(sent).Free)
	require.Eventually(t, func() bool { return len(agent.executions.callsOf()) > 0 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, []runs.Pair{{Assignment: first, Fence: 1}}, agent.executions.callsOf(), "only the first executes")
	// and it still waits while the first holds the slot: a start that comes later is caught too
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo // nothing happens is what the test shows
	require.Zero(t, count(agent.wire.sent(), acceptedOf(second)), "the second still waits")
	agent.executions.end(runs.Pair{Assignment: first, Fence: 1})
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeStarted && e.Assignment == second
	})
}

// Under a leader with standbys the age of an assignment counts its wait for a slot on the agent
// too; without them nothing is counted here.
func TestAnAssignmentsAgeCountsItsWaitOnTheAgent(t *testing.T) {
	t.Parallel()
	for name, tested := range map[string]struct {
		fence protocol.FenceBound
		age   int64
	}{"a leader with standbys": {fence: 20, age: 90}, "one without": {}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var passed atomic.Int64
			began := time.Now()
			agent := newMachineWith(t, 1, nil, func(options *runs.Options) {
				options.Now = func() time.Time { return began.Add(time.Duration(passed.Load())) }
			})
			agent.wire.welcomed(1)
			agent.Welcomed(protocol.Welcome{Type: protocol.TypeWelcome, Generation: 1, FenceSeconds: tested.fence})
			first, second := uuid.New(), uuid.New()
			require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, first, 1, 1)))
			require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, second, 1, 2)))

			passed.Store(int64(90 * time.Second))
			agent.executions.end(runs.Pair{Assignment: first, Fence: 1})

			require.Eventually(t, func() bool { return len(agent.executions.callsOf()) == 2 }, 5*time.Second, 5*time.Millisecond)
			require.Equal(t, tested.age, agent.executions.ageOf(runs.Pair{Assignment: second, Fence: 1}))
			require.Zero(t, agent.executions.ageOf(runs.Pair{Assignment: first, Fence: 1}))
		})
	}
}

// The self-fence stops every executing pair and keeps them abandoned until a welcome took the list:
// they report no verdict (B85).
func TestTheFenceAbandonsWhatExecutes(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 3, 1)))
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeStarted
	})
	agent.Fence()
	agent.wire.await(t, releasedOf(run))
	require.Zero(t, count(agent.wire.sent(), finishedOf(run)))
	hello := agent.Hello(uuid.New(), "test", protocol.Limits{CPUs: 1, Memory: 1, Processes: 1})
	require.Equal(t, []protocol.AssignmentFence{{Assignment: run, Fence: 3}}, hello.Abandoned)
	agent.welcome(2)
	require.Equal(t, hello.Abandoned, agent.Hello(uuid.New(), "test", limits()).Abandoned, "a welcome alone does not say the end is written")
}

// The welcome alone proves nothing was written: the pair is listed until a settled names it (B85).
func TestAnAbandonmentIsListedUntilItIsSettled(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 3, 1)))
	agent.wire.await(t, startedOf(run, 3))
	agent.Fence()
	listed := []protocol.AssignmentFence{{Assignment: run, Fence: 3}}
	for generation := range int64(3) {
		require.Equal(t, listed, agent.Hello(uuid.New(), "test", limits()).Abandoned, "welcome %d", generation)
		agent.welcome(generation + 2)
	}
}

// A settled of the pair's fence, or of every fence, takes it off the list; one of another does not.
func TestASettledTakesAnAbandonmentOffTheList(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		fence  int64
		listed int
	}{{fence: 3}, {fence: 0}, {fence: 2, listed: 1}} {
		agent := newMachine(t, 1, nil)
		run := uuid.New()
		require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 3, 1)))
		agent.wire.await(t, startedOf(run, 3))
		agent.Fence()
		agent.Hello(uuid.New(), "test", limits())
		agent.welcome(2)

		require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, testCase.fence)))

		require.Len(t, agent.Hello(uuid.New(), "test", limits()).Abandoned, testCase.listed, "settled fence %d", testCase.fence)
	}
}

// The leader gives a higher fence only after it ended the older one.
func TestAHigherFenceTakesAnAbandonmentOffTheList(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	agent.Fence()
	agent.welcome(2)

	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 1)))

	agent.wire.await(t, startedOf(run, 2))
	require.Empty(t, agent.Hello(uuid.New(), "test", limits()).Abandoned)
}

// The relay learns once that the leader wants no more of an abandoned pair's log, however often
// the pair is listed; one abandoned after a hello keeps its log until the next welcome.
func TestAnAbandonedPairsLogEndsOnce(t *testing.T) {
	t.Parallel()
	learned := make(chan runs.Pair, 8)
	agent := newMachineWith(t, 1, nil, func(options *runs.Options) { options.Settled = func(pair runs.Pair, _ runs.Ending) { learned <- pair } })
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	agent.Hello(uuid.New(), "test", limits())
	agent.Fence()
	agent.welcome(2) // of a hello that did not list the pair
	select {
	case pair := <-learned:
		t.Fatalf("the log of %v went before a welcome of a hello that listed it", pair)
	case <-time.After(50 * time.Millisecond):
	}

	for generation := range int64(3) {
		require.Len(t, agent.Hello(uuid.New(), "test", limits()).Abandoned, 1)
		agent.welcome(generation + 3)
	}
	require.Equal(t, runs.Pair{Assignment: run, Fence: 1}, <-learned)
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	select {
	case pair := <-learned:
		t.Fatalf("told again: %v", pair)
	case <-time.After(50 * time.Millisecond):
	}
}

// A restarted agent has a new session, by which the leader ends what the former one held: the list
// is not kept.
func TestARestartedAgentListsNoAbandonment(t *testing.T) {
	t.Parallel()
	kept := newStore()
	former := newMachine(t, 1, kept)
	run := uuid.New()
	require.NoError(t, former.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	former.wire.await(t, startedOf(run, 1))
	former.Fence()
	former.wire.await(t, releasedOf(run))

	hello, _ := restarted(t, kept)

	require.Empty(t, hello.Abandoned)
}

// The list is bounded among the pairs a welcome has taken: the oldest go, said on an event.
func TestTheAbandonedListIsBounded(t *testing.T) {
	t.Parallel()
	agent := newAbandoning(t)
	agent.abandon(6)
	agent.Hello(uuid.New(), "test", limits())
	agent.welcome(2)
	newest := agent.abandon(64)
	agent.Hello(uuid.New(), "test", limits())
	agent.welcome(3)

	require.ElementsMatch(t, newest, agent.Hello(uuid.New(), "test", limits()).Abandoned)
	require.Equal(t, int64(6), agent.dropped.Load())
}

// What one welcome takes together is still dropped in the order it was given up, not in the order a
// map is walked: the welcome says who may go, the fence says who is older.
func TestTheAbandonedListDropsTheOldestOfOneWelcome(t *testing.T) {
	t.Parallel()
	agent := newAbandoning(t)
	agent.Hello(uuid.New(), "test", limits())
	agent.abandon(6) // after the hello: the welcome that follows does not take them
	agent.welcome(2)
	newest := agent.abandon(64)
	agent.Hello(uuid.New(), "test", limits())
	agent.welcome(3)

	require.ElementsMatch(t, newest, agent.Hello(uuid.New(), "test", limits()).Abandoned)
	require.Equal(t, int64(6), agent.dropped.Load())
}

// A pair no welcome has seen is never dropped, whatever the bound: nobody would end its run.
func TestAnUnseenAbandonmentIsNeverDropped(t *testing.T) {
	t.Parallel()
	agent := newAbandoning(t)
	oldest := agent.abandon(6)
	agent.welcome(2) // of no hello: it restores the leader's authority alone
	newest := agent.abandon(64)

	require.ElementsMatch(t, append(oldest, newest...), agent.Hello(uuid.New(), "test", limits()).Abandoned)
	require.Zero(t, agent.dropped.Load())
}

// abandoning is a machine of 70 slots that counts the abandonments it dropped.
type abandoning struct {
	*machine
	t       *testing.T
	seq     int64
	dropped atomic.Int64
}

func newAbandoning(t *testing.T) *abandoning {
	t.Helper()
	built := &abandoning{t: t}
	built.machine = newMachineWith(t, 70, nil, func(options *runs.Options) {
		options.Emitter = wideevent.EmitterFunc(func(event *wideevent.Event) {
			for _, field := range event.Fields() {
				if count, is := field.Value.(int); is && field.Key == "runs.dropped" {
					built.dropped.Add(int64(count))
				}
			}
		})
	})
	return built
}

// abandon assigns count runs, fences and answers their pairs.
func (a *abandoning) abandon(count int) []protocol.AssignmentFence {
	a.t.Helper()
	var pairs []protocol.AssignmentFence
	for range count {
		run := uuid.New()
		a.seq++
		require.NoError(a.t, a.Frame(protocol.TypeAssign, assignFrame(a.t, run, 1, a.seq)))
		pairs = append(pairs, protocol.AssignmentFence{Assignment: run, Fence: 1})
	}
	a.Fence()
	return pairs
}

// After a restart the kept outcomes are held in the hello and reported again, the kept releases
// sent again (B84, B86).
func TestKeptOutcomesAndReleasesOutlastARestart(t *testing.T) {
	t.Parallel()
	kept := newStore()
	decided, released := uuid.New(), uuid.New()
	require.NoError(t, kept.WriteOutcome(protocol.Held{Assignment: decided, Fence: 4, Outcome: &protocol.Outcome{Verdict: "red"}, LogBytes: 7}))
	require.NoError(t, kept.WriteReleased(protocol.Released{Type: protocol.TypeReleased, Assignment: released, Fence: 2, Sandbox: "s"}))
	agent := newMachine(t, 2, kept)
	require.NoError(t, agent.Restore())
	hello := agent.Hello(uuid.New(), "test", protocol.Limits{CPUs: 1, Memory: 1, Processes: 1})
	require.Len(t, hello.HeldAssignments(), 1)
	require.Equal(t, decided, hello.HeldAssignments()[0].Assignment)
	require.Equal(t, int64(7), hello.HeldAssignments()[0].LogBytes)
	require.Equal(t, 0, hello.Capacity.Free)

	agent.welcome(1)
	agent.Deliver()
	agent.wire.await(t, finishedOf(decided))
	agent.wire.await(t, releasedOf(released))
	require.Equal(t, 2, capacityAfter(t, agent.wire, releasedOf(released)).Free, "the capacity queued after the release")
	require.Eventually(t, func() bool { return !kept.hasReleased(released) }, 5*time.Second, 5*time.Millisecond,
		"a delivered capacity reflects the release")
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, decided, 4)))
	require.Eventually(t, func() bool { return !kept.hasOutcome(decided) }, 5*time.Second, 5*time.Millisecond)
}

// A run that executes is held in the hello with its fence (B86).
func TestAnExecutingRunIsHeld(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 5, 1)))
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeStarted
	})
	hello := agent.Hello(uuid.New(), "test", protocol.Limits{CPUs: 1, Memory: 1, Processes: 1})
	held := hello.HeldAssignments()
	require.Len(t, held, 1)
	require.Equal(t, run, held[0].Assignment)
	require.Equal(t, int64(5), held[0].Fence)
	require.Nil(t, held[0].Outcome, "no outcome yet")
	require.Equal(t, int64(33), held[0].LogBytes, "the log it has (B86)")
	require.Equal(t, []uuid.UUID{run}, hello.Occupied)
}

// A malformed assign or settled is an error: the socket closes with 1007 (B82).
func TestAMalformedFrameIsAnError(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	require.ErrorIs(t, agent.Frame(protocol.TypeAssign, []byte(`{"type":"assign","assignment":"not a uuid"}`)), protocol.ErrMalformed)
	require.ErrorIs(t, agent.Frame(protocol.TypeSettled, []byte(`{"type":"settled"}`)), protocol.ErrMalformed)
	require.NoError(t, agent.Frame("prepare", []byte(`{"type":"prepare"}`)), "an unknown type is ignored")
}

// A removal that leaves something keeps the pair's slot occupied and is tried again until nothing
// is left; released is kept and sent only then, and the agent counts the leftover meanwhile (B84,
// B86, B90).
func TestALeftoverKeepsItsSlotUntilItIsRemoved(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	agent.executions.failRemovals.Store(3)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
	agent.wire.await(t, finishedOf(run))
	require.Eventually(t, func() bool { return agent.Leftovers() == 1 }, 5*time.Second, 5*time.Millisecond)
	require.Zero(t, count(agent.wire.sent(), releasedOf(run)), "no release while something is left")
	require.Equal(t, 0, lastCapacity(agent.wire.sent()).Free, "the slot stays occupied")
	agent.wire.await(t, releasedOf(run))
	require.Zero(t, agent.Leftovers())
	require.Equal(t, 1, capacityAfter(t, agent.wire, releasedOf(run)).Free)
}

func startedOf(run uuid.UUID, fence int64) func(any) bool {
	return func(frame any) bool {
		e, ok := frame.(protocol.AssignmentEvent)
		return ok && e.Type == protocol.TypeStarted && e.Assignment == run && e.Fence == fence
	}
}

func limits() protocol.Limits { return protocol.Limits{CPUs: 1, Memory: 1, Processes: 1} }

// Capacity reports go in the order of the transitions they count: their sequences never go back,
// and the one that acknowledges an assign counts its slot (B84).
func TestCapacityReportsGoInOrder(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	var assigned []uuid.UUID
	for seq := range int64(4) {
		run := uuid.New()
		assigned = append(assigned, run)
		require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, seq+1)))
	}
	require.Eventually(t, func() bool { return lastCapacity(agent.wire.sent()).SeenSeq == 4 }, 5*time.Second, 5*time.Millisecond)
	agent.executions.end(runs.Pair{Assignment: assigned[0], Fence: 1})
	agent.wire.await(t, startedOf(assigned[2], 1))
	var seen int64
	released := 0
	for _, frame := range agent.wire.sent() {
		if releasedOf(assigned[0])(frame) {
			released = 1
		}
		capacity, ok := frame.(protocol.CapacityReport)
		if !ok {
			continue
		}
		require.GreaterOrEqual(t, capacity.SeenSeq, seen)
		seen = capacity.SeenSeq
		require.Len(t, capacity.Occupied, int(seen)-released, "every acknowledged assign occupies its slot until its release")
		require.Equal(t, max(0, capacity.Runs-len(capacity.Occupied)), capacity.Free)
	}
	require.Equal(t, 0, lastCapacity(agent.wire.sent()).Free, "three waiting or executing, one waits")
}

// finished goes only after the outcome was kept durably: a failing write is tried again (B86).
func TestFinishedWaitsForTheKeptOutcome(t *testing.T) {
	t.Parallel()
	kept := newStore()
	kept.failOutcomes.Store(3)
	agent := newMachine(t, 1, kept)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
	sent := agent.wire.await(t, finishedOf(run))
	require.JSONEq(t, `{"neighbours":1}`, string(sent.(protocol.Finished).Load), "the load goes with the verdict (B133)")
	require.True(t, kept.hasOutcome(run))
	held, err := kept.Outcomes()
	require.NoError(t, err)
	require.JSONEq(t, `{"neighbours":1}`, string(held[0].Load), "and is kept with it, for the next hello")
	require.LessOrEqual(t, kept.failOutcomes.Load(), int32(-1), "written after three failures")
}

// A pair settled while its outcome is being kept reports nothing, and its kept outcome goes (B83,
// B86).
func TestASettledDecidingPairReportsNothing(t *testing.T) {
	t.Parallel()
	kept := newStore()
	kept.hold = make(chan struct{})
	agent := newMachine(t, 1, kept)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
	require.Eventually(t, func() bool { return !agent.Holding() }, 5*time.Second, 5*time.Millisecond, "deciding")
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	close(kept.hold)
	agent.wire.await(t, releasedOf(run))
	require.Zero(t, count(agent.wire.sent(), finishedOf(run)))
	require.Eventually(t, func() bool { return !kept.hasOutcome(run) }, 5*time.Second, 5*time.Millisecond, "no resurrection")
}

// A release is kept and sent on every delivering connection until a capacity that reflects it was
// delivered; a settled does not drop it (B84).
func TestAReleaseWaitsForADeliveredCapacity(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	agent.wire.connect(false)
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	require.Eventually(t, func() bool { return agent.store.hasReleased(run) }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.True(t, agent.store.hasReleased(run), "no connection took it")

	agent.wire.connect(true)
	agent.welcome(2)
	agent.Deliver()
	agent.wire.await(t, releasedOf(run))
	require.Eventually(t, func() bool { return !agent.store.hasReleased(run) }, 5*time.Second, 5*time.Millisecond)
}

// A higher fence's pair waits for the older pair's release: the older keeps its slot until its
// sandbox is gone, and no more than Runs execute (B83, B84).
func TestAHigherFenceWaitsForTheOlderRelease(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	agent.executions.failRemovals.Store(3)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 2)))
	require.Eventually(t, func() bool { return agent.Leftovers() == 1 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, []runs.Pair{{Assignment: run, Fence: 1}}, agent.executions.callsOf(), "the new pair waits for the slot")
	agent.wire.await(t, startedOf(run, 2))
	frames := agent.wire.sent()
	require.Less(t, indexOf(frames, releasedOf(run)), indexOf(frames, startedOf(run, 2)))
}

// While fenced nothing starts, received pairs included; they are abandoned like executing ones,
// and a welcome restores the leader's authority (B85).
func TestTheFenceHoldsEveryStart(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	executing, waiting, later := uuid.New(), uuid.New(), uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, executing, 1, 1)))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, waiting, 1, 2)))
	agent.wire.await(t, startedOf(executing, 1))
	agent.Fence()
	agent.wire.await(t, releasedOf(executing))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, later, 1, 3)))
	time.Sleep(50 * time.Millisecond)
	require.Len(t, agent.executions.callsOf(), 1, "nothing starts while fenced")
	hello := agent.Hello(uuid.New(), "test", limits())
	require.ElementsMatch(t, []protocol.AssignmentFence{{Assignment: executing, Fence: 1}, {Assignment: waiting, Fence: 1}}, hello.Abandoned)

	agent.welcome(2)
	agent.Deliver()
	agent.wire.await(t, startedOf(later, 1))
}

// A welcome acknowledges only the abandonments its hello listed: one after the hello goes in the
// next (B85).
func TestAWelcomeTakesOnlyItsHellosAbandonments(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	require.Empty(t, agent.Hello(uuid.New(), "test", limits()).Abandoned)
	agent.Fence()
	agent.welcome(2)
	require.Equal(t, []protocol.AssignmentFence{{Assignment: run, Fence: 1}}, agent.Hello(uuid.New(), "test", limits()).Abandoned)
}

// After a restart only the highest fence's outcome of a run is held; a lower one goes (B83, B86).
func TestRestoreKeepsTheHighestFence(t *testing.T) {
	t.Parallel()
	kept := newStore()
	run := uuid.New()
	require.NoError(t, kept.WriteOutcome(protocol.Held{Assignment: run, Fence: 1, Outcome: &protocol.Outcome{Verdict: "red"}}))
	require.NoError(t, kept.WriteOutcome(protocol.Held{Assignment: run, Fence: 2, Outcome: &protocol.Outcome{Verdict: "green"}}))
	require.NoError(t, kept.WriteReleased(protocol.Released{Type: protocol.TypeReleased, Assignment: run, Fence: 1, Sandbox: "s"}))
	agent := newMachine(t, 1, kept)
	require.NoError(t, agent.Restore())
	hello := agent.Hello(uuid.New(), "test", limits())
	held := hello.HeldAssignments()
	require.Len(t, held, 1)
	require.Equal(t, int64(2), held[0].Fence)
	require.Eventually(t, func() bool { outcomes, _ := kept.Outcomes(); return len(outcomes) == 1 }, 5*time.Second, 5*time.Millisecond)
	require.True(t, kept.hasReleased(run), "the release goes with a delivered capacity")
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	require.Empty(t, agent.executions.callsOf(), "a lower fence is dropped")
}

// The agent's stop reports no free slot, ends what executes errored "the agent stopped" and
// returns once the leader settled the verdict (B86).
func TestTheStopEndsItsRunsErrored(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		agent.Stop(context.Background())
	}()
	finished := agent.wire.await(t, finishedOf(run)).(protocol.Finished)
	require.Equal(t, runs.SummaryAgentStopped, finished.Outcome.Summary)
	require.Equal(t, "errored", finished.Outcome.Verdict)
	select {
	case <-stopped:
		t.Fatal("the stop returned before the verdict was settled")
	case <-time.After(50 * time.Millisecond):
	}
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	<-stopped
	require.Equal(t, 0, lastCapacity(agent.wire.sent()).Free)
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, uuid.New(), 1, 2)))
	time.Sleep(20 * time.Millisecond)
	require.Len(t, agent.executions.callsOf(), 1, "nothing starts after the stop")
}

// A frame the sender took before a new welcome never reaches the new connection: Send carries its
// generation and the socket refuses another one (B84's seenSeq counts per generation).
func TestAFrameNeverCrossesGenerations(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	agent.wire.holding, agent.wire.release = make(chan struct{}), make(chan struct{})
	agent.wire.hold = func(frame any) bool { c, ok := frame.(protocol.CapacityReport); return ok && c.SeenSeq == 5 }
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, uuid.New(), 1, 5)))
	<-agent.wire.holding
	agent.welcome(2)
	agent.Deliver()
	close(agent.wire.release)
	require.Eventually(t, func() bool { return lastCapacity(agent.wire.sent()).Runs == 1 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	for _, frame := range agent.wire.sent() {
		capacity, ok := frame.(protocol.CapacityReport)
		require.False(t, ok && capacity.SeenSeq == 5, "the old generation's capacity went out on the new connection")
	}
}

// A stalled removal of the store holds neither the fence nor a settled: removals run outside the
// machine's lock (B85).
func TestAStalledRemovalHoldsNotTheFence(t *testing.T) {
	t.Parallel()
	kept := newStore()
	kept.holdRemovals = make(chan struct{})
	agent := newMachine(t, 2, kept)
	defer close(kept.holdRemovals)
	first, second := uuid.New(), uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, first, 1, 1)))
	agent.executions.end(runs.Pair{Assignment: first, Fence: 1})
	agent.wire.await(t, releasedOf(first))
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, first, 1)))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, second, 1, 2)))
	agent.wire.await(t, startedOf(second, 1))
	fenced := make(chan struct{})
	go func() {
		defer close(fenced)
		agent.Fence()
	}()
	select {
	case <-fenced:
	case <-time.After(2 * time.Second):
		t.Fatal("the fence waited for a removal of the store")
	}
	agent.wire.await(t, releasedOf(second))
}

// A pair whose execution ended before the fence keeps its outcome: the fence abandons only what
// runs or waits; after the next welcome finished goes again and the hello holds it (B85, B86).
func TestADecidingPairKeepsItsOutcomeThroughTheFence(t *testing.T) {
	t.Parallel()
	kept := newStore()
	kept.hold = make(chan struct{})
	agent := newMachine(t, 1, kept)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
	require.Eventually(t, func() bool { return !agent.Holding() }, 5*time.Second, 5*time.Millisecond, "deciding")
	agent.wire.connect(false) // the fence follows a lost leader
	agent.Fence()
	close(kept.hold)
	require.Eventually(t, func() bool { return kept.hasReleased(run) }, 5*time.Second, 5*time.Millisecond)
	require.True(t, kept.hasOutcome(run), "kept")

	hello := agent.Hello(uuid.New(), "test", limits())
	require.Empty(t, hello.Abandoned)
	require.Len(t, hello.HeldAssignments(), 1)
	require.Equal(t, "green", hello.HeldAssignments()[0].Outcome.Verdict)
	agent.wire.connect(true)
	agent.welcome(2)
	agent.Deliver()
	agent.wire.await(t, finishedOf(run))
}

// A pair whose outcome was kept during the fence is held and reported after a restart too (B86).
func TestADecidingPairsOutcomeOutlastsTheFenceAndARestart(t *testing.T) {
	t.Parallel()
	kept := newStore()
	kept.hold = make(chan struct{})
	first := newMachine(t, 1, kept)
	run := uuid.New()
	require.NoError(t, first.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	first.executions.end(runs.Pair{Assignment: run, Fence: 1})
	require.Eventually(t, func() bool { return !first.Holding() }, 5*time.Second, 5*time.Millisecond, "deciding")
	first.wire.connect(false)
	first.Fence()
	close(kept.hold)
	require.Eventually(t, func() bool { return kept.hasReleased(run) }, 5*time.Second, 5*time.Millisecond)
	first.Close()
	first.Wait()

	kept.hold = nil
	again := newMachine(t, 1, kept)
	require.NoError(t, again.Restore())
	hello := again.Hello(uuid.New(), "test", limits())
	require.Empty(t, hello.Abandoned)
	held := hello.HeldAssignments()
	require.Len(t, held, 1)
	require.Equal(t, run, held[0].Assignment)
	require.Equal(t, "green", held[0].Outcome.Verdict)
	again.welcome(3)
	again.Deliver()
	again.wire.await(t, finishedOf(run))
	require.NoError(t, again.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	require.Eventually(t, func() bool { return !kept.hasOutcome(run) }, 5*time.Second, 5*time.Millisecond, "settled drops it")
}

// While the agent removes an earlier process's leftovers nothing starts, neither a welcome's
// assignment nor an assign, and its capacity has no free slot; Cleaned starts them (B86).
func TestNothingStartsWhileTheAgentCleans(t *testing.T) {
	t.Parallel()
	agent := newMachineWith(t, 2, nil, func(options *runs.Options) { options.Cleaning = true })
	delivered, assigned := uuid.New(), uuid.New()
	agent.welcome(1)
	agent.Welcomed(protocol.Welcome{Type: protocol.TypeWelcome, Generation: 1, Assignments: []protocol.Assign{
		{Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: delivered, Fence: 1, Project: uuid.New(), Command: []string{"true"}},
	}})
	agent.Deliver()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, assigned, 1, 1)))
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, agent.executions.callsOf(), "nothing starts while the agent cleans")
	require.Equal(t, 0, lastCapacity(agent.wire.sent()).Free)

	agent.Cleaned()
	agent.wire.await(t, startedOf(delivered, 1))
	agent.wire.await(t, startedOf(assigned, 1))
}

// Flush returns once the stop's last frames were written: a sender that holds the last capacity,
// with nothing else queued, holds it (B84, B86).
func TestFlushWaitsForTheLastFrames(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	agent.wire.holding, agent.wire.release = make(chan struct{}), make(chan struct{})
	var released sync.Once
	letGo := func() { released.Do(func() { close(agent.wire.release) }) }
	t.Cleanup(letGo) // runs before the machine's cleanup, should the test fail while it holds
	agent.wire.hold = func(frame any) bool {
		capacity, ok := frame.(protocol.CapacityReport)
		return ok && capacity.Free == 0 && len(capacity.Occupied) == 0 // the stop's last
	}
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		agent.Stop(context.Background())
	}()
	agent.wire.await(t, finishedOf(run))
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	<-agent.wire.holding
	<-stopped
	flushed := make(chan struct{})
	go func() {
		defer close(flushed)
		agent.Flush(context.Background())
	}()
	select {
	case <-flushed:
		t.Fatal("Flush returned before the last capacity was written")
	case <-time.After(50 * time.Millisecond):
	}
	letGo()
	<-flushed
	frames := agent.wire.sent()
	require.Positive(t, count(frames, releasedOf(run)))
	require.Equal(t, 0, lastCapacity(frames).Free)
	require.Empty(t, lastCapacity(frames).Occupied, "the stop's last capacity went out")
}

// Close ends a sandbox's removal that waits for its context: Wait does not outlive it (B86).
func TestCloseEndsARemovalInFlight(t *testing.T) {
	t.Parallel()
	removing, giveUp := make(chan struct{}), make(chan struct{})
	executor := executorFunc(func(ctx context.Context, assign protocol.Assign, started func(time.Time)) runs.Execution {
		started(time.Now())
		return runs.Execution{Outcome: protocol.Outcome{Verdict: "green"}, Release: func(ctx context.Context) (runs.Release, error) {
			close(removing)
			select {
			case <-ctx.Done():
			case <-giveUp: // the test failed: its cleanup must not hang
			}
			return runs.Release{}, errors.New("removal interrupted")
		}}
	})
	agent := newMachineWith(t, 1, nil, func(options *runs.Options) { options.Executor = executor })
	t.Cleanup(func() { close(giveUp) })
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, uuid.New(), 1, 1)))
	<-removing
	agent.Close()
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		agent.Wait()
	}()
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("Wait outlived Close while a removal waited for its context")
	}
}

// executorFunc is an Executor of one function.
type executorFunc func(ctx context.Context, assign protocol.Assign, started func(time.Time)) runs.Execution

func (f executorFunc) Execute(ctx context.Context, assign protocol.Assign, started func(time.Time)) runs.Execution {
	return f(ctx, assign, started)
}

// A hundred removals at once leave nothing parked behind: each one's link to Close goes with it
// (goleak at the package's end).
func TestManyRemovalsLeaveNothingBehind(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 100, nil)
	assigned := make([]uuid.UUID, 100)
	for index := range assigned {
		assigned[index] = uuid.New()
		require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, assigned[index], 1, int64(index+1))))
	}
	for _, run := range assigned {
		agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
	}
	require.Eventually(t, func() bool { return lastCapacity(agent.wire.sent()).Free == 100 }, 10*time.Second, 5*time.Millisecond)
}

// lateRemovals executes until its context ends; its sandbox's removal waits until let goes.
type lateRemovals struct {
	started chan uuid.UUID
	letGo   chan struct{}
}

func newLateRemovals() *lateRemovals {
	return &lateRemovals{started: make(chan uuid.UUID, 4), letGo: make(chan struct{})}
}

func (l *lateRemovals) Execute(ctx context.Context, assign protocol.Assign, started func(time.Time)) runs.Execution {
	started(time.Now())
	l.started <- assign.Assignment
	<-ctx.Done()
	return runs.Execution{Outcome: protocol.Outcome{Verdict: "errored"}, Release: func(context.Context) (runs.Release, error) {
		<-l.letGo
		return runs.Release{Sandbox: "sandbox-" + assign.Assignment.String()}, nil
	}}
}

// restarted is a machine on kept after a restart: what it holds in its hello, its last capacity
// once delivered, and the releases it sent.
func restarted(t *testing.T, kept *store) (protocol.Hello, *machine) {
	t.Helper()
	again := newMachine(t, 1, kept)
	require.NoError(t, again.Restore())
	hello := again.Hello(uuid.New(), "test", limits())
	again.welcome(9)
	again.Deliver()
	require.Eventually(t, func() bool { return lastCapacity(again.wire.sent()).Runs == 1 }, 5*time.Second, 5*time.Millisecond)
	return hello, again
}

// Frames may be queued after the stop returned; each one is backed by the store, so the next
// start's hello and its first frames tell the leader what the last connection did not (B86).
func TestWhatTheStopCouldNotSendTheNextStartSends(t *testing.T) {
	t.Parallel()
	t.Run("a removal that ends after the stop", func(t *testing.T) {
		t.Parallel()
		kept, late := newStore(), newLateRemovals()
		first := newMachineWith(t, 1, kept, func(options *runs.Options) { options.Executor = late })
		run := uuid.New()
		require.NoError(t, first.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
		<-late.started
		bounded, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		first.Stop(bounded) // its removal goes on past the stop's bound
		first.wire.connect(false)
		close(late.letGo) // released and capacity are queued now, with no connection to take them
		require.Eventually(t, func() bool { return kept.hasReleased(run) }, 5*time.Second, 5*time.Millisecond)
		first.Close()
		first.Wait()

		hello, again := restarted(t, kept)
		require.Len(t, hello.HeldAssignments(), 1, "the verdict the stop gave is held")
		require.Equal(t, runs.SummaryAgentStopped, hello.HeldAssignments()[0].Outcome.Summary)
		again.wire.await(t, releasedOf(run))
		require.Empty(t, capacityAfter(t, again.wire, releasedOf(run)).Occupied, "the leader's view of the slot ends right")
	})
	t.Run("an execution the fence abandoned", func(t *testing.T) {
		t.Parallel()
		kept, late := newStore(), newLateRemovals()
		first := newMachineWith(t, 1, kept, func(options *runs.Options) { options.Executor = late })
		run := uuid.New()
		require.NoError(t, first.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
		<-late.started
		first.wire.connect(false)
		first.Fence()
		bounded, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		first.Stop(bounded)
		close(late.letGo)
		require.Eventually(t, func() bool { return kept.hasReleased(run) }, 5*time.Second, 5*time.Millisecond)
		first.Close()
		first.Wait()

		hello, again := restarted(t, kept)
		require.Empty(t, hello.HeldAssignments(), "an abandoned run has no verdict: the leader errs it as restarted")
		again.wire.await(t, releasedOf(run))
		require.Empty(t, capacityAfter(t, again.wire, releasedOf(run)).Occupied)
	})
	t.Run("a removal that succeeds as the machine closes", func(t *testing.T) {
		t.Parallel()
		kept, late := newStore(), newLateRemovals()
		first := newMachineWith(t, 1, kept, func(options *runs.Options) { options.Executor = late })
		run := uuid.New()
		require.NoError(t, first.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
		<-late.started
		bounded, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		first.Stop(bounded)
		first.Close()
		close(late.letGo) // the removal succeeds after Close
		first.Wait()
		require.True(t, kept.hasReleased(run), "the release was kept before the machine ended")

		hello, again := restarted(t, kept)
		require.Len(t, hello.HeldAssignments(), 1)
		again.wire.await(t, releasedOf(run))
		require.Empty(t, capacityAfter(t, again.wire, releasedOf(run)).Occupied)
	})
	t.Run("a reconnect after the stop", func(t *testing.T) {
		t.Parallel()
		kept := newStore()
		first := newMachine(t, 1, kept)
		run := uuid.New()
		require.NoError(t, first.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
		first.wire.await(t, startedOf(run, 1))
		bounded, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		first.Stop(bounded) // never settled
		first.wire.connect(false)
		first.welcome(2)
		first.Deliver() // finished and capacity again, with no connection to take them
		first.Close()
		first.Wait()

		hello, again := restarted(t, kept)
		require.Len(t, hello.HeldAssignments(), 1, "the verdict is held")
		again.wire.await(t, finishedOf(run))
		require.Empty(t, capacityAfter(t, again.wire, finishedOf(run)).Occupied)
	})
}

// A higher fence of a run waits while the older one still executes or releases, even with a slot
// free: one run has one log and one directory (B89).
func TestAHigherFenceWaitsForItsRunsOlderExecution(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	agent.executions.failRemovals.Store(3)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 2)))
	require.Eventually(t, func() bool { return agent.Leftovers() == 1 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, []runs.Pair{{Assignment: run, Fence: 1}}, agent.executions.callsOf(), "a slot is free, but the run's older execution releases")
	agent.wire.await(t, startedOf(run, 2))
	frames := agent.wire.sent()
	require.Less(t, indexOf(frames, releasedOf(run)), indexOf(frames, startedOf(run, 2)))
}

// hookCall is one call of Follow or Settled.
type hookCall struct {
	hook     string
	pair     runs.Pair
	why      runs.Ending
	restored bool
}

// hooksOf records the relay's hooks of a machine, each called outside its lock; a Settled of
// panicFence panics.
func hooksOf(agent **machine, calls chan hookCall, panicFence int64) func(options *runs.Options) {
	return func(options *runs.Options) {
		options.Follow = func(pair runs.Pair, restored bool) {
			(*agent).Holding() // takes the machine's lock: the hooks run outside it
			calls <- hookCall{hook: "follow", pair: pair, restored: restored}
		}
		options.Settled = func(pair runs.Pair, why runs.Ending) {
			(*agent).Holding()
			calls <- hookCall{hook: "settled", pair: pair, why: why}
			if pair.Fence == panicFence {
				panic("the relay broke")
			}
		}
	}
}

func next(t *testing.T, calls chan hookCall) hookCall {
	t.Helper()
	select {
	case call := <-calls:
		return call
	case <-time.After(5 * time.Second):
		t.Fatal("no call of the relay's hooks")
		return hookCall{}
	}
}

// The relay learns a pair's log at its start and the leader's settled of it; a higher fence
// retires the older pair before the newer one is followed; a panic stops nothing after it; a
// settled pair is told once (B89).
func TestTheRelayFollowsAPairsLogUntilTheLeaderWantsNoMore(t *testing.T) {
	t.Parallel()
	calls := make(chan hookCall, 16)
	var agent *machine
	agent = newMachineWith(t, 2, nil, hooksOf(&agent, calls, 9))
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	require.Equal(t, hookCall{hook: "follow", pair: runs.Pair{Assignment: run, Fence: 1}}, next(t, calls))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 2)))
	require.Equal(t, hookCall{hook: "settled", pair: runs.Pair{Assignment: run, Fence: 1}, why: runs.EndRetired}, next(t, calls))
	require.Equal(t, hookCall{hook: "follow", pair: runs.Pair{Assignment: run, Fence: 2}}, next(t, calls), "after the older pair's release")
	agent.executions.end(runs.Pair{Assignment: run, Fence: 2})
	agent.wire.await(t, finishedOf(run))
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 2)))
	require.Equal(t, hookCall{hook: "settled", pair: runs.Pair{Assignment: run, Fence: 2}, why: runs.EndSettled}, next(t, calls))
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 2)))

	panicking := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, panicking, 9, 3)))
	require.Equal(t, "follow", next(t, calls).hook)
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, panicking, 9)))
	require.Equal(t, runs.EndSettled, next(t, calls).why)
	after := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, after, 1, 4)))
	require.Equal(t, hookCall{hook: "follow", pair: runs.Pair{Assignment: after, Fence: 1}}, next(t, calls), "a panic of Settled stops nothing after it")
	select {
	case call := <-calls:
		t.Fatalf("told again: %+v", call)
	case <-time.After(50 * time.Millisecond):
	}
}

// An abandonment the leader took ends its pair's log; a restart follows each kept outcome's log
// (B85, B86, B89).
func TestTheRelayLearnsAbandonmentsAndKeptOutcomes(t *testing.T) {
	t.Parallel()
	calls := make(chan hookCall, 16)
	kept := newStore()
	decided := uuid.New()
	require.NoError(t, kept.WriteOutcome(protocol.Held{Assignment: decided, Fence: 3, Outcome: &protocol.Outcome{Verdict: "green"}}))
	var agent *machine
	agent = newMachineWith(t, 1, kept, hooksOf(&agent, calls, -1))
	require.NoError(t, agent.Restore())
	require.Equal(t, hookCall{hook: "follow", pair: runs.Pair{Assignment: decided, Fence: 3}, restored: true}, next(t, calls), "its log is final on disk")

	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	require.Equal(t, "follow", next(t, calls).hook)
	agent.Fence()
	agent.Hello(uuid.New(), "test", limits())
	agent.welcome(2)
	require.Equal(t, hookCall{hook: "settled", pair: runs.Pair{Assignment: run, Fence: 1}, why: runs.EndAbandoned}, next(t, calls))
}

// Settled learns once every pair whose log the leader wants no more of: one a welcome took
// abandoned, one a higher fence retired, and an abandoned one the leader settles later (B85, B89).
func TestSettledLearnsAbandonedAndRetiredPairsOnce(t *testing.T) {
	t.Parallel()
	learned := make(chan runs.Pair, 8)
	agent := newMachineWith(t, 2, nil, func(options *runs.Options) { options.Settled = func(pair runs.Pair, _ runs.Ending) { learned <- pair } })
	abandoned, acknowledged, retired := uuid.New(), uuid.New(), uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, abandoned, 1, 1)))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, acknowledged, 1, 2)))
	agent.wire.await(t, startedOf(abandoned, 1))
	agent.wire.await(t, startedOf(acknowledged, 1))
	agent.Fence()
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, abandoned, 1)))
	require.Equal(t, runs.Pair{Assignment: abandoned, Fence: 1}, <-learned, "an abandoned pair the leader settles")
	agent.Hello(uuid.New(), "test", limits())
	agent.welcome(2)
	require.Equal(t, runs.Pair{Assignment: acknowledged, Fence: 1}, <-learned, "an abandonment a welcome took")

	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, retired, 1, 1)))
	agent.wire.await(t, startedOf(retired, 1))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, retired, 2, 2)))
	require.Equal(t, runs.Pair{Assignment: retired, Fence: 1}, <-learned, "a retired pair")
	select {
	case pair := <-learned:
		t.Fatalf("told again: %v", pair)
	case <-time.After(50 * time.Millisecond):
	}
}

// A run's next pair starts only once the Settled of its retired pair has returned: the relay may
// remove the run's log in it, whose path the next pair writes (B89).
func TestABlockedSettledHoldsTheRunsNextPair(t *testing.T) {
	t.Parallel()
	inSettled, letGo := make(chan struct{}), make(chan struct{})
	agent := newMachineWith(t, 2, nil, func(options *runs.Options) {
		options.Settled = func(_ runs.Pair, why runs.Ending) {
			if why == runs.EndRetired {
				close(inSettled)
				<-letGo
			}
		}
	})
	var once sync.Once
	release := func() { once.Do(func() { close(letGo) }) }
	t.Cleanup(release) // before the machine's cleanup, should the test fail while Settled waits
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 2)))
	<-inSettled
	agent.wire.await(t, releasedOf(run)) // the older pair's execution ended and released
	time.Sleep(50 * time.Millisecond)    //nolint:forbidigo // nothing happens is what the test shows
	require.Equal(t, []runs.Pair{{Assignment: run, Fence: 1}}, agent.executions.callsOf(), "the next pair waits for the Settled's return")
	release()
	agent.wire.await(t, startedOf(run, 2))
}

// The relay's hooks never wait behind a store removal that does not end: a later pair's Settled
// comes while an earlier pair's outcome removal hangs.
func TestTheHooksNeverWaitForTheStore(t *testing.T) {
	t.Parallel()
	kept := newStore()
	kept.holdRemovals = make(chan struct{})
	defer close(kept.holdRemovals)
	learned := make(chan runs.Pair, 4)
	agent := newMachineWith(t, 2, kept, func(options *runs.Options) {
		options.Settled = func(pair runs.Pair, _ runs.Ending) { learned <- pair }
	})
	first, second := uuid.New(), uuid.New()
	for seq, run := range []uuid.UUID{first, second} {
		require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, int64(seq+1))))
		agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
		agent.wire.await(t, finishedOf(run))
	}
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, first, 1))) // its outcome's removal hangs
	require.Equal(t, runs.Pair{Assignment: first, Fence: 1}, <-learned)
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, second, 1)))
	select {
	case pair := <-learned:
		require.Equal(t, runs.Pair{Assignment: second, Fence: 1}, pair)
	case <-time.After(5 * time.Second):
		t.Fatal("the Settled waited behind a store removal")
	}
}

func unitResultsOf(run uuid.UUID) func(any) bool {
	return func(frame any) bool { r, ok := frame.(protocol.UnitResults); return ok && r.Assignment == run }
}

// A unit run's results are kept before the outcome that names them, and go just before the
// finished that carries their length and SHA-256, again after a reconnect (B123).
func TestUnitResultsGoJustBeforeTheirFinished(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	agent.executions.results = json.RawMessage(`{"units": ["a"]}`)
	run := uuid.New()
	agent.welcome(1)
	agent.Deliver()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
	finished := agent.wire.await(t, finishedOf(run)).(protocol.Finished)
	frames := agent.wire.sent()
	results := frames[indexOf(frames, finishedOf(run))-1].(protocol.UnitResults)
	require.Equal(t, `{"units":["a"]}`, string(results.Results))
	require.Equal(t, protocol.ReferenceOf(results.Results), *finished.UnitResults)
	kept, err := agent.store.UnitResults(runs.Pair{Assignment: run, Fence: 1})
	require.NoError(t, err)
	require.Equal(t, results, kept)
	require.Equal(t, []string{"results", "outcome"}, agent.store.writesInOrder(), "the results are durable before an outcome names them")

	agent.wire.connect(true)
	agent.welcome(2)
	agent.Deliver()
	require.Eventually(t, func() bool { return count(agent.wire.sent(), finishedOf(run)) == 2 }, 5*time.Second, 5*time.Millisecond)
	frames = agent.wire.sent()
	last := len(frames) - 1
	for !finishedOf(run)(frames[last]) {
		last--
	}
	require.True(t, unitResultsOf(run)(frames[last-1]), "resent with its finished")
}

// A kept outcome whose results are gone is not restored: the leader ends the assignment as at a
// restart (B86, B123); one whose results are kept is resent with them.
func TestAKeptOutcomeWithoutItsResultsIsNotRestored(t *testing.T) {
	t.Parallel()
	kept := newStore()
	whole, lost, other, otherFence := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	for _, run := range []uuid.UUID{whole, lost, other, otherFence} {
		results, reference, err := protocol.NewUnitResults(run, 1, json.RawMessage(`{"units":1}`))
		require.NoError(t, err)
		require.NoError(t, kept.WriteOutcome(protocol.Held{Assignment: run, Fence: 1, Outcome: &protocol.Outcome{Verdict: "green"}, UnitResults: &reference}))
		switch run {
		case whole:
			require.NoError(t, kept.WriteUnitResults(results))
		case other:
			results.Results = json.RawMessage(`{"units":2}`)
			require.NoError(t, kept.WriteUnitResults(results))
		case otherFence: // the same results, written by the assignment's next fence over its one file
			results.Fence = 2
			require.NoError(t, kept.WriteUnitResults(results))
		}
	}
	agent := newMachine(t, 1, kept)
	require.NoError(t, agent.Restore())
	hello := agent.Hello(uuid.New(), "test", protocol.Limits{CPUs: 1, Memory: 1, Processes: 1})
	require.Len(t, hello.HeldAssignments(), 1)
	require.Equal(t, whole, hello.HeldAssignments()[0].Assignment)
	require.Eventually(t, func() bool { return !kept.hasOutcome(lost) && !kept.hasOutcome(other) && !kept.hasOutcome(otherFence) }, 5*time.Second, 5*time.Millisecond,
		"an outcome whose results are gone, others or another fence's goes")

	agent.welcome(1)
	agent.Deliver()
	agent.wire.await(t, finishedOf(whole))
	frames := agent.wire.sent()
	require.True(t, unitResultsOf(whole)(frames[indexOf(frames, finishedOf(whole))-1]))
}

// A build's results the frame cannot carry are named the build's, never a unit's (B123).
func TestResultsTheFrameCannotCarryNameTheirKind(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	agent.executions.results = json.RawMessage(`"` + strings.Repeat("x", protocol.MaximumUnitResultsBytes) + `"`)
	build := uuid.New()
	agent.welcome(1)
	agent.Deliver()
	frame, err := json.Marshal(protocol.Assign{
		Type: protocol.TypeAssign, Kind: protocol.KindBuild, Assignment: build, Fence: 1, Seq: 1, Run: uuid.New(), Project: uuid.New(),
		Build: &protocol.BuildAssignment{Plan: units.Plan{Patterns: []string{"./..."}, Candidates: []string{"."}}, Environment: model.GoEnvironment{GoArch: "amd64"}},
	})
	require.NoError(t, err)
	require.NoError(t, agent.Frame(protocol.TypeAssign, frame))
	agent.executions.end(runs.Pair{Assignment: build, Fence: 1})
	finished := agent.wire.await(t, finishedOf(build)).(protocol.Finished)
	require.Equal(t, "the build's results could not be reported: they exceed the frame's bound of 3145728 bytes", finished.Outcome.Summary)
}

// Results the frame cannot carry, past its bound or not UTF-8, end the assignment errored, without
// results: never a frame the leader refuses at every resend (B123).
func TestResultsTheFrameCannotCarryEndTheAssignmentErrored(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		results json.RawMessage
		cause   string
	}{
		"past the bound": {json.RawMessage(`"` + strings.Repeat("x", protocol.MaximumUnitResultsBytes) + `"`), "they exceed the frame's bound of 3145728 bytes"},
		"not UTF-8":      {json.RawMessage("{\"a\":\"\xff\xfe\"}"), "they are not UTF-8"},
		"not JSON":       {json.RawMessage(`{"a":`), "they are not JSON"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			agent := newMachine(t, 1, nil)
			agent.executions.results = test.results
			run := uuid.New()
			agent.welcome(1)
			agent.Deliver()
			require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
			agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
			finished := agent.wire.await(t, finishedOf(run)).(protocol.Finished)
			require.Equal(t, "errored", finished.Outcome.Verdict)
			require.Equal(t, "the assignment's results could not be reported: "+test.cause, finished.Outcome.Summary)
			require.Nil(t, finished.UnitResults)
			require.Zero(t, count(agent.wire.sent(), unitResultsOf(run)))
		})
	}
}

func staleOf(run uuid.UUID, fence int64) func(any) bool {
	return func(frame any) bool {
		s, ok := frame.(protocol.Stale)
		return ok && s.Assignment == run && s.Fence == fence
	}
}

// A pair whose image moved runs nothing and keeps no outcome: its stale names the digests read,
// goes again at a repeated assign and at the next connection's delivery, and its hello holds it
// without an outcome; its sandbox's release frees the slot, and the run's next fence executes (B83).
func TestAPairWhoseImageMovedIsRejectedUntilTheNextFence(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	moved := map[string]string{"example.com/sandbox:1": "sha256:bbb"}
	agent.executions.moved = map[runs.Pair]map[string]string{{Assignment: run, Fence: 1}: moved}
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	stale := agent.wire.await(t, staleOf(run, 1)).(protocol.Stale)
	require.Equal(t, protocol.TypeStale, stale.Type)
	require.Equal(t, moved, stale.Digests)
	agent.wire.await(t, releasedOf(run))
	require.Equal(t, 1, capacityAfter(t, agent.wire, releasedOf(run)).Free, "the release frees the slot")
	require.False(t, agent.store.hasOutcome(run), "a rejected pair keeps no outcome")
	require.Zero(t, count(agent.wire.sent(), finishedOf(run)), "and reports no finished")

	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 2)))
	require.Eventually(t, func() bool { return count(agent.wire.sent(), staleOf(run, 1)) == 2 }, 5*time.Second, 5*time.Millisecond,
		"a repeated assign gets the stale again")
	hello := agent.Hello(uuid.New(), "1", protocol.Limits{CPUs: 1, Memory: 1, Processes: 1})
	require.Len(t, hello.Holding, 1)
	var held protocol.Held
	require.NoError(t, json.Unmarshal(hello.Holding[0], &held))
	require.Equal(t, run, held.Assignment)
	require.Equal(t, int64(1), held.Fence)
	require.Nil(t, held.Outcome, "held without an outcome")
	agent.welcome(2)
	agent.Deliver()
	require.Eventually(t, func() bool { return count(agent.wire.sent(), staleOf(run, 1)) == 3 }, 5*time.Second, 5*time.Millisecond,
		"the next connection gets it again")

	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 1)))
	agent.executions.end(runs.Pair{Assignment: run, Fence: 2})
	finished := agent.wire.await(t, finishedOf(run)).(protocol.Finished)
	require.Equal(t, int64(2), finished.Fence)
	agent.Deliver()
	testwait.Never(t, func() bool { return count(agent.wire.sent(), staleOf(run, 1)) > 3 }, 100*time.Millisecond, 10*time.Millisecond,
		"the next fence retired the rejected pair")
}
