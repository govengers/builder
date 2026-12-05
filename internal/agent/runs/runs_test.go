package runs_test

import (
	"context"
	"encoding/json"
	"errors"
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
	stopped []runs.Pair
	// failRemovals are the removals that leave something before one succeeds.
	failRemovals atomic.Int32
}

func newExecutions() *executions {
	return &executions{started: map[runs.Pair]chan struct{}{}, ends: map[runs.Pair]chan protocol.Outcome{}}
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

func (e *executions) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	key := runs.Pair{Run: assign.Run, Fence: assign.Fence}
	e.mutex.Lock()
	e.calls = append(e.calls, key)
	e.mutex.Unlock()
	begun, end := e.channels(key)
	started(time.Now())
	close(begun)
	release := func(context.Context) (runs.Release, error) {
		if e.failRemovals.Add(-1) >= 0 {
			return runs.Release{}, errors.New("the network is still in use")
		}
		return runs.Release{Sandbox: "sandbox-" + assign.Run.String()}, nil
	}
	select {
	case outcome := <-end:
		return runs.Execution{Outcome: outcome, Digest: "sha256:aaa", LogBytes: 12, Stages: json.RawMessage(`{}`), Release: release}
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

// store is a Store in memory.
type store struct {
	mutex    sync.Mutex
	outcomes map[uuid.UUID]protocol.Held
	released map[uuid.UUID]protocol.Released
}

func newStore() *store {
	return &store{outcomes: map[uuid.UUID]protocol.Held{}, released: map[uuid.UUID]protocol.Released{}}
}

func (s *store) WriteOutcome(held protocol.Held) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.outcomes[held.Run] = held
	return nil
}

func (s *store) RemoveOutcome(run uuid.UUID) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.outcomes, run)
	return nil
}

func (s *store) Outcomes() ([]protocol.Held, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var outcomes []protocol.Held
	for _, held := range s.outcomes {
		outcomes = append(outcomes, held)
	}
	return outcomes, nil
}

func (s *store) WriteReleased(released protocol.Released) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.released[released.Run] = released
	return nil
}

func (s *store) RemoveReleased(run uuid.UUID) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.released, run)
	return nil
}

func (s *store) Releases() ([]protocol.Released, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var releases []protocol.Released
	for _, released := range s.released {
		releases = append(releases, released)
	}
	return releases, nil
}

func (s *store) hasOutcome(run uuid.UUID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	_, found := s.outcomes[run]
	return found
}

// wire is the frames the machine sent; connected says whether a connection delivers.
type wire struct {
	mutex     sync.Mutex
	frames    []any
	connected bool
}

func (w *wire) send(frame any) error {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if !w.connected {
		return errors.New("no connection")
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
	return func(frame any) bool { f, ok := frame.(protocol.Finished); return ok && f.Run == run }
}

func releasedOf(run uuid.UUID) func(any) bool {
	return func(frame any) bool { r, ok := frame.(protocol.Released); return ok && r.Run == run }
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
	if kept == nil {
		kept = newStore()
	}
	built := &machine{executions: newExecutions(), store: kept, wire: &wire{connected: true}}
	created, err := runs.New(runs.Options{
		Runs: slots, Executor: built.executions, Store: kept, Send: built.wire.send, Emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
		ReleaseBackoff: 20 * time.Millisecond,
	})
	require.NoError(t, err)
	built.Machine = created
	t.Cleanup(func() {
		created.Fence() // stops what still runs
		created.Close()
		created.Wait()
	})
	return built
}

func assignFrame(t *testing.T, run uuid.UUID, fence, seq int64) []byte {
	t.Helper()
	data, err := json.Marshal(protocol.Assign{Type: protocol.TypeAssign, Run: run, Fence: fence, Seq: seq, Project: uuid.New(), Command: []string{"true"}})
	require.NoError(t, err)
	return data
}

func settledFrame(t *testing.T, run uuid.UUID, fence int64) []byte {
	t.Helper()
	data, err := json.Marshal(protocol.Settled{Type: protocol.TypeSettled, Run: run, Fence: fence, State: "finished"})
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
	agent.wire.await(t, func(frame any) bool { e, ok := frame.(protocol.RunEvent); return ok && e.Type == protocol.TypeStarted })
	require.True(t, agent.Holding())
	capacity := lastCapacity(agent.wire.sent())
	require.Equal(t, 1, capacity.Free, "its slot taken")
	require.Equal(t, int64(1), capacity.SeenSeq)

	agent.executions.end(runs.Pair{Run: run, Fence: 1})
	agent.wire.await(t, releasedOf(run))
	frames := agent.wire.sent()
	require.True(t, agent.store.hasOutcome(run), "kept until settled")
	finished := agent.wire.await(t, finishedOf(run)).(protocol.Finished)
	require.Equal(t, "green", finished.Outcome.Verdict)
	require.Equal(t, "sha256:aaa", finished.Digest)
	require.Equal(t, 2, lastCapacity(agent.wire.sent()).Free, "the release frees the slot")
	require.False(t, agent.Holding())
	require.Less(t, indexOf(frames, finishedOf(run)), indexOf(frames, releasedOf(run)), "finished before released")

	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	require.False(t, agent.store.hasOutcome(run), "a settled pair keeps no outcome")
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
	agent.wire.await(t, func(frame any) bool { e, ok := frame.(protocol.RunEvent); return ok && e.Type == protocol.TypeStarted })
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 2)))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 3)))
	agent.executions.end(runs.Pair{Run: run, Fence: 2})
	agent.wire.await(t, releasedOf(run))
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 4)))
	require.Eventually(t, func() bool { return count(agent.wire.sent(), finishedOf(run)) == 2 }, 5*time.Second, 5*time.Millisecond,
		"a reported pair's finished goes again")
	require.Equal(t, []runs.Pair{{Run: run, Fence: 2}}, agent.executions.callsOf(), "one execution")
}

// A higher fence while the older one executes stops the older and runs the new one (B83).
func TestAHigherFenceStopsTheOlderPair(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, func(frame any) bool { e, ok := frame.(protocol.RunEvent); return ok && e.Type == protocol.TypeStarted })
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 2, 2)))
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.RunEvent)
		return ok && e.Type == protocol.TypeStarted && e.Fence == 2
	})
	require.Equal(t, []runs.Pair{{Run: run, Fence: 1}, {Run: run, Fence: 2}}, agent.executions.callsOf())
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
	agent.wire.await(t, func(frame any) bool { e, ok := frame.(protocol.RunEvent); return ok && e.Type == protocol.TypeStarted })
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	agent.wire.await(t, releasedOf(run))
	require.Zero(t, count(agent.wire.sent(), finishedOf(run)))
	require.Equal(t, 1, lastCapacity(agent.wire.sent()).Free)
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
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, []runs.Pair{{Run: first, Fence: 1}}, agent.executions.callsOf(), "the second waits")
	capacity := lastCapacity(agent.wire.sent())
	require.Equal(t, 0, capacity.Free)
	require.Equal(t, int64(2), capacity.SeenSeq)
	agent.executions.end(runs.Pair{Run: first, Fence: 1})
	agent.wire.await(t, func(frame any) bool {
		e, ok := frame.(protocol.RunEvent)
		return ok && e.Type == protocol.TypeStarted && e.Run == second
	})
}

// The self-fence stops every executing pair and keeps them abandoned until a welcome took the list:
// they report no verdict (B85).
func TestTheFenceAbandonsWhatExecutes(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 3, 1)))
	agent.wire.await(t, func(frame any) bool { e, ok := frame.(protocol.RunEvent); return ok && e.Type == protocol.TypeStarted })
	agent.Fence()
	agent.wire.await(t, releasedOf(run))
	require.Zero(t, count(agent.wire.sent(), finishedOf(run)))
	hello := agent.Hello(uuid.New(), "test", protocol.Limits{CPUs: 1, Memory: 1, Processes: 1})
	require.Equal(t, []protocol.RunFence{{Run: run, Fence: 3}}, hello.Abandoned)
	agent.Welcomed(protocol.Welcome{Type: protocol.TypeWelcome, Generation: 2})
	require.Empty(t, agent.Hello(uuid.New(), "test", protocol.Limits{CPUs: 1, Memory: 1, Processes: 1}).Abandoned, "taken by the welcome")
}

// After a restart the kept outcomes are held in the hello and reported again, the kept releases
// sent again (B84, B86).
func TestKeptOutcomesAndReleasesOutlastARestart(t *testing.T) {
	t.Parallel()
	kept := newStore()
	decided, released := uuid.New(), uuid.New()
	require.NoError(t, kept.WriteOutcome(protocol.Held{Run: decided, Fence: 4, Outcome: &protocol.Outcome{Verdict: "red"}, LogBytes: 7}))
	require.NoError(t, kept.WriteReleased(protocol.Released{Type: protocol.TypeReleased, Run: released, Fence: 2, Sandbox: "s"}))
	agent := newMachine(t, 2, kept)
	require.NoError(t, agent.Restore())
	hello := agent.Hello(uuid.New(), "test", protocol.Limits{CPUs: 1, Memory: 1, Processes: 1})
	require.Len(t, hello.HeldRuns(), 1)
	require.Equal(t, decided, hello.HeldRuns()[0].Run)
	require.Equal(t, int64(7), hello.HeldRuns()[0].LogBytes)
	require.Equal(t, 0, hello.Capacity.Free)

	agent.Welcomed(protocol.Welcome{Type: protocol.TypeWelcome, Generation: 1})
	agent.Deliver()
	agent.wire.await(t, finishedOf(decided))
	agent.wire.await(t, releasedOf(released))
	require.Equal(t, 2, lastCapacity(agent.wire.sent()).Free)
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, decided, 4)))
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, released, 2)))
	outcomes, _ := kept.Outcomes()
	releases, _ := kept.Releases()
	require.Empty(t, outcomes)
	require.Empty(t, releases)
}

// A run that executes is held in the hello with its fence (B86).
func TestAnExecutingRunIsHeld(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 5, 1)))
	agent.wire.await(t, func(frame any) bool { e, ok := frame.(protocol.RunEvent); return ok && e.Type == protocol.TypeStarted })
	hello := agent.Hello(uuid.New(), "test", protocol.Limits{CPUs: 1, Memory: 1, Processes: 1})
	held := hello.HeldRuns()
	require.Len(t, held, 1)
	require.Equal(t, run, held[0].Run)
	require.Equal(t, int64(5), held[0].Fence)
	require.Nil(t, held[0].Outcome, "no outcome yet")
	require.Equal(t, []uuid.UUID{run}, hello.Occupied)
}

// A malformed assign or settled is an error: the socket closes with 1007 (B82).
func TestAMalformedFrameIsAnError(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	require.ErrorIs(t, agent.Frame(protocol.TypeAssign, []byte(`{"type":"assign","run":"not a uuid"}`)), protocol.ErrMalformed)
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
	agent.executions.end(runs.Pair{Run: run, Fence: 1})
	agent.wire.await(t, finishedOf(run))
	require.Eventually(t, func() bool { return agent.Leftovers() == 1 }, 5*time.Second, 5*time.Millisecond)
	require.Zero(t, count(agent.wire.sent(), releasedOf(run)), "no release while something is left")
	require.Equal(t, 0, lastCapacity(agent.wire.sent()).Free, "the slot stays occupied")
	agent.wire.await(t, releasedOf(run))
	require.Zero(t, agent.Leftovers())
	require.Equal(t, 1, lastCapacity(agent.wire.sent()).Free)
}

// The agent's stop reports no free slot, ends every executing pair with finished errored "the
// agent stopped", removes and releases its sandbox, starts nothing more, and returns once the
// leader settled the verdict: one it had not written would be dropped with the connection (B86).
func TestTheAgentsStopEndsItsRunsErrored(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	run, waiting := uuid.New(), uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, func(frame any) bool { e, ok := frame.(protocol.RunEvent); return ok && e.Type == protocol.TypeStarted })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		agent.Stop(ctx)
		close(stopped)
	}()
	finished := agent.wire.await(t, finishedOf(run)).(protocol.Finished)
	select {
	case <-stopped:
		require.FailNow(t, "the stop returned before the leader settled the verdict")
	case <-time.After(100 * time.Millisecond):
	}
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	<-stopped
	require.Equal(t, "errored", finished.Outcome.Verdict)
	require.Equal(t, runs.SummaryAgentStopped, finished.Outcome.Summary)
	agent.wire.await(t, releasedOf(run))
	require.Equal(t, 0, lastCapacity(agent.wire.sent()).Free, "no free slot once stopping")
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, waiting, 1, 2)))
	time.Sleep(50 * time.Millisecond)
	require.Len(t, agent.executions.callsOf(), 1, "nothing starts after the stop")
}
