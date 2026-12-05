// Package runs is the agent's state machine of its assignments (design B83, B84, B86): one pair
// per {run, fence}, from `received` through `preparing`, `running`, `decided` and `reported` to
// `settled`, or `stopping` for a pair settled before its end, kept as a tombstone once settled or
// decided; the agent's slots and the capacity it reports; the outcomes and releases it keeps until
// the leader takes them; and the runs it stopped for a lost leader (`abandoned`, B85). Executions
// go through Executor, which W8f's sandboxes implement.
package runs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
)

// Pair names one assignment of a run: the run and its fence (B83).
type Pair struct {
	Run   uuid.UUID
	Fence int64
}

// State is a pair's place in its life (B83).
type State string

// The states of a pair (B83).
const (
	Received  State = "received"
	Preparing State = "preparing"
	Running   State = "running"
	Decided   State = "decided"
	Reported  State = "reported"
	Settled   State = "settled"
	Stopping  State = "stopping"
	// Abandoned is a pair the self-fence stopped (B85), kept until a leader took the list.
	Abandoned State = "abandoned"
)

// active says whether a pair executes or waits to: its assign starts nothing again.
func (s State) active() bool { return s == Received || s == Preparing || s == Running || s == Stopping }

// Executor executes an assignment (W8f): Execute runs it until it ends or ctx ends (a settled
// pair, the self-fence, the agent's stop) and answers its end; started is told once the runner
// acknowledged the command's start (B87).
type Executor interface {
	Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) Execution
}

// Execution is an execution's end: its verdict, the digest of the image it ran, its log's length
// and its stage times (B86). Release removes its sandbox (container, network, files) once the
// agent kept and reported its outcome: an error means something is left, and Release is called
// again, removing only what is left, while the pair's slot stays occupied (B84, B86, B90).
type Execution struct {
	Outcome  protocol.Outcome
	Digest   string
	LogBytes int64
	Stages   json.RawMessage
	Release  func(ctx context.Context) (Release, error)
}

// Release is a removed sandbox as `released` names it (B84).
type Release struct {
	Sandbox string
	Facts   json.RawMessage
}

// Store keeps what the agent must not lose across its restart (B84, B86): a pair's decided outcome
// until it is settled, and a sandbox's release until the pair is settled after it was sent. Every
// write is durable when it returns.
type Store interface {
	WriteOutcome(held protocol.Held) error
	RemoveOutcome(run uuid.UUID) error
	Outcomes() ([]protocol.Held, error)
	WriteReleased(released protocol.Released) error
	RemoveReleased(run uuid.UUID) error
	Releases() ([]protocol.Released, error)
}

// Options are a Machine's dependencies; every field but Now and ReleaseBackoff is required. Runs
// is the agent's slots (RUNS_AT_ONCE); Send writes a frame on the connection that delivers,
// failing without one. ReleaseBackoff is the first wait before a removal is tried again, 0.5 s
// when zero; it doubles to 30 s.
type Options struct {
	Runs           int
	Executor       Executor
	Store          Store
	Send           func(frame any) error
	Emitter        wideevent.Emitter
	Now            func() time.Time
	ReleaseBackoff time.Duration
}

// Machine is the agent's state of its assignments.
type Machine struct {
	options Options

	mutex sync.Mutex
	pairs map[uuid.UUID]*pair // by run: a run's newest fence, active or a tombstone
	// retiring are older pairs of a run a higher fence replaced while they executed: they hold
	// their slots until their sandboxes are released.
	retiring map[*pair]bool
	// seenSeq is the highest assign sequence of the current generation processed (B84).
	seenSeq int64
	// abandoned are the pairs the self-fence stopped, until a welcome took them (B85).
	abandoned map[uuid.UUID]int64
	// stopped is the agent's stop (B86): no pair starts any more.
	stopped bool
	wait    sync.WaitGroup
	// leftovers are the sandboxes whose removal left something; closing ends their retries.
	leftovers int
	closing   chan struct{}
	closeOnce sync.Once
	// reported is closed and replaced whenever a decided pair's finished went out or it was settled.
	reported chan struct{}
}

// pair is one {run, fence}.
type pair struct {
	assign   protocol.Assign
	state    State
	stop     context.CancelFunc
	occupies bool // its slot is taken, from its start until its release
	held     *protocol.Held
	released *protocol.Released
}

// New checks the options.
func New(options Options) (*Machine, error) {
	if options.Runs < 0 || options.Executor == nil || options.Store == nil || options.Send == nil || options.Emitter == nil {
		return nil, errors.New("runs: Runs, the Executor, the Store, Send and the Emitter are required")
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.ReleaseBackoff <= 0 {
		options.ReleaseBackoff = releaseFirst
	}
	return &Machine{
		options: options, pairs: map[uuid.UUID]*pair{}, retiring: map[*pair]bool{}, abandoned: map[uuid.UUID]int64{}, closing: make(chan struct{}),
		reported: make(chan struct{}),
	}, nil
}

// Restore takes what the store kept from before a restart (B86): each kept outcome is a decided
// pair, held in the hello and reported again; each kept release is sent again. Restore runs
// before the first hello.
func (m *Machine) Restore() error {
	outcomes, err := m.options.Store.Outcomes()
	if err != nil {
		return fmt.Errorf("runs: the kept outcomes: %w", err)
	}
	releases, err := m.options.Store.Releases()
	if err != nil {
		return fmt.Errorf("runs: the kept releases: %w", err)
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	for _, held := range outcomes {
		m.pairs[held.Run] = &pair{assign: protocol.Assign{Run: held.Run, Fence: held.Fence}, state: Decided, held: &held}
	}
	for _, released := range releases {
		kept, found := m.pairs[released.Run]
		if !found || kept.assign.Fence != released.Fence {
			kept = &pair{assign: protocol.Assign{Run: released.Run, Fence: released.Fence}, state: Reported}
			m.pairs[released.Run] = kept
		}
		kept.released = &released
	}
	return nil
}

// Hello is the agent's hello as its state stands (B82, B86): its slots with none free, the runs
// whose slots it occupies, the runs it holds an outcome or a running sandbox of, the runs it
// abandoned.
func (m *Machine) Hello(session uuid.UUID, version string, limits protocol.Limits) protocol.Hello {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	hello := protocol.Hello{
		Type: protocol.TypeHello, Session: session, Version: version, Limits: limits, Capacity: protocol.Capacity{Runs: m.options.Runs},
		Occupied: m.occupied(), Holding: []json.RawMessage{}, Abandoned: []protocol.RunFence{},
	}
	for _, run := range m.sortedRuns() {
		kept := m.pairs[run]
		switch {
		case kept.held != nil && (kept.state == Decided || kept.state == Reported):
			hello.Holding = append(hello.Holding, encode(*kept.held))
		case kept.state == Preparing || kept.state == Running:
			hello.Holding = append(hello.Holding, encode(protocol.Held{Run: run, Fence: kept.assign.Fence}))
		}
	}
	for run, fence := range m.abandoned {
		hello.Abandoned = append(hello.Abandoned, protocol.RunFence{Run: run, Fence: fence})
	}
	sort.Slice(hello.Abandoned, func(left, right int) bool {
		return hello.Abandoned[left].Run.String() < hello.Abandoned[right].Run.String()
	})
	return hello
}

func encode(held protocol.Held) json.RawMessage {
	data, err := json.Marshal(held)
	if err != nil {
		panic(fmt.Sprintf("runs: a held run does not encode: %v", err)) // fixed fields only
	}
	return data
}

// Welcomed takes a new generation's welcome (B82, B83): its sequences start again, the leader took
// the abandoned list, and each delivered assignment is taken as an assign. Nothing is sent here:
// the connection delivers once Welcomed returned, then Deliver sends.
func (m *Machine) Welcomed(welcome protocol.Welcome) {
	m.mutex.Lock()
	m.seenSeq = 0
	clear(m.abandoned)
	m.mutex.Unlock()
	for _, assign := range welcome.Assignments {
		m.assign(assign)
	}
}

// Deliver sends, on a connection that just began to deliver, what the leader must hear again
// (B84, B86): every finished not settled, every release not settled after it, and the capacity.
func (m *Machine) Deliver() {
	m.mutex.Lock()
	var frames []any
	for _, run := range m.sortedRuns() {
		kept := m.pairs[run]
		if kept.held != nil && (kept.state == Decided || kept.state == Reported) {
			frames = append(frames, finished(*kept.held))
			if kept.state == Decided {
				kept.state = Reported
				m.signalReported()
			}
		}
		if kept.released != nil {
			frames = append(frames, *kept.released)
		}
	}
	frames = append(frames, m.capacity())
	m.mutex.Unlock()
	m.sendAll(frames...)
	m.startWaiting()
}

// Frame takes a text frame of the delivering connection: assign and settled (B83); other types
// are the hub's business or come later. A malformed one is an error: the socket closes with 1007.
func (m *Machine) Frame(frameType string, data []byte) error {
	switch frameType {
	case protocol.TypeAssign:
		var assign protocol.Assign
		if err := protocol.Decode(data, &assign); err != nil {
			return err
		}
		m.assign(assign)
	case protocol.TypeSettled:
		var settled protocol.Settled
		if err := protocol.Decode(data, &settled); err != nil {
			return err
		}
		m.settle(settled)
	}
	return nil
}

// assign takes an assign (B83): a pair it knows starts nothing (active: it goes on; decided or
// reported: finished goes again); a lower fence than the run's known one is dropped; a new or
// higher fence is received and starts once a slot is free (B84).
func (m *Machine) assign(assign protocol.Assign) {
	m.mutex.Lock()
	m.seenSeq = max(m.seenSeq, assign.Seq)
	kept, found := m.pairs[assign.Run]
	var resend []any
	switch {
	case found && assign.Fence < kept.assign.Fence:
		// an older assignment of the run: dropped
	case found && assign.Fence == kept.assign.Fence:
		if kept.held != nil && (kept.state == Decided || kept.state == Reported) {
			resend = append(resend, finished(*kept.held))
		}
	case found && kept.state.active():
		// a higher fence while the older one runs: the leader moved the run on (B83); the older
		// stops, and the new one waits for its slot
		kept.state = Stopping
		if kept.stop != nil {
			kept.stop()
		}
		m.retiring[kept] = true
		m.pairs[assign.Run] = &pair{assign: assign, state: Received}
	default:
		m.pairs[assign.Run] = &pair{assign: assign, state: Received}
	}
	resend = append(resend, m.capacity())
	m.mutex.Unlock()
	m.sendAll(resend...)
	m.startWaiting()
}

// settle takes a settled (B83, B86): an active pair stops and releases its sandbox; a decided or
// reported one is a tombstone, its kept outcome removed; a release kept for it goes too.
func (m *Machine) settle(settled protocol.Settled) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	kept, found := m.pairs[settled.Run]
	if !found || (settled.Fence != 0 && settled.Fence < kept.assign.Fence) {
		return
	}
	switch {
	case kept.state == Received:
		kept.state = Settled // never started: no sandbox to stop
	case kept.state.active():
		kept.state = Stopping
		if kept.stop != nil {
			kept.stop()
		}
	case kept.state == Decided || kept.state == Reported:
		kept.state = Settled
		m.signalReported()
		if err := m.options.Store.RemoveOutcome(settled.Run); err != nil {
			m.report("runs.remove_outcome", settled.Run, err)
		}
	}
	if kept.released != nil {
		if err := m.options.Store.RemoveReleased(settled.Run); err != nil {
			m.report("runs.remove_released", settled.Run, err)
		}
		kept.released = nil
	}
}

// startWaiting starts received pairs, oldest sequence first, while slots are free.
func (m *Machine) startWaiting() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.stopped {
		return
	}
	var waiting []*pair
	for _, kept := range m.pairs {
		if kept.state == Received {
			waiting = append(waiting, kept)
		}
	}
	sort.Slice(waiting, func(left, right int) bool { return waiting[left].assign.Seq < waiting[right].assign.Seq })
	for _, kept := range waiting {
		if len(m.occupied()) >= m.options.Runs {
			return
		}
		m.start(kept)
	}
}

// start runs a pair's execution; the lock is held.
func (m *Machine) start(kept *pair) {
	ctx, cancel := context.WithCancel(context.Background())
	kept.state, kept.stop, kept.occupies = Preparing, cancel, true
	assign := kept.assign
	m.wait.Go(func() {
		defer cancel()
		m.sendAll(protocol.RunEvent{Type: protocol.TypeAccepted, Run: assign.Run, Fence: assign.Fence, Sandbox: "cold", At: m.options.Now()},
			m.capacityLocked()) // events lost without a connection are not sent again; the verdict is
		execution := m.options.Executor.Execute(ctx, assign, func(startedAt time.Time) {
			m.mutex.Lock()
			if kept.state == Preparing {
				kept.state = Running
			}
			m.mutex.Unlock()
			m.sendAll(protocol.RunEvent{Type: protocol.TypeStarted, Run: assign.Run, Fence: assign.Fence, At: startedAt})
		})
		m.ended(kept, execution)
	})
}

// ended takes an execution's end (B86): a pair still active is decided, its outcome kept durably
// before finished is sent; a stopped or abandoned one reports nothing. Then the sandbox goes and its
// release is kept and sent, which frees the slot (B84).
func (m *Machine) ended(kept *pair, execution Execution) {
	m.mutex.Lock()
	decide := kept.state == Preparing || kept.state == Running
	assign := kept.assign
	m.mutex.Unlock()
	if decide {
		m.mutex.Lock()
		if m.stopped {
			// the agent's stop ended it: its verdict says so, whatever the executor saw (B86)
			execution.Outcome = protocol.Outcome{Verdict: "errored", Summary: SummaryAgentStopped}
		}
		m.mutex.Unlock()
		m.decide(kept, assign, execution)
	}
	release, removed := m.release(assign, execution)
	if !removed {
		return // the agent stops: the leftover stays, and its next start removes it (B86)
	}
	released := protocol.Released{Type: protocol.TypeReleased, Run: assign.Run, Fence: assign.Fence, Sandbox: release.Sandbox, Facts: release.Facts}
	if err := m.options.Store.WriteReleased(released); err != nil {
		m.report("runs.write_released", assign.Run, err)
	}
	m.mutex.Lock()
	kept.occupies = false
	delete(m.retiring, kept)
	if kept.state == Stopping {
		kept.state = Settled
	} else {
		kept.released = &released // sent again after a reconnect until the pair is settled (B84)
	}
	if kept.state == Settled {
		if err := m.options.Store.RemoveReleased(assign.Run); err != nil {
			m.report("runs.remove_released", assign.Run, err)
		}
	}
	m.mutex.Unlock()
	m.sendAll(released, m.capacityLocked())
	m.startWaiting()
}

// The backoff of a removal that left something (B66, B86).
const (
	releaseFirst = 500 * time.Millisecond
	releaseCap   = 30 * time.Second
)

// release removes an execution's sandbox, again with backoff while something is left: the pair's
// slot stays occupied and the agent counts a leftover meanwhile (B84, B86, B90). It answers false
// when the agent stopped first.
func (m *Machine) release(assign protocol.Assign, execution Execution) (Release, bool) {
	if execution.Release == nil {
		return Release{}, true
	}
	wait := m.options.ReleaseBackoff
	for attempt := 0; ; attempt++ {
		release, err := execution.Release(context.Background())
		if err == nil {
			if attempt > 0 {
				m.leftover(-1)
			}
			return release, true
		}
		if attempt == 0 {
			m.leftover(1)
		}
		m.report("runs.leftover", assign.Run, err)
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-m.closing:
			timer.Stop()
			return Release{}, false
		}
		wait = min(2*wait, releaseCap)
	}
}

// leftover counts a sandbox whose removal left something.
func (m *Machine) leftover(delta int) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.leftovers += delta
}

// Leftovers is how many sandboxes are left that the agent keeps removing: it is not ready
// meanwhile (B86, B101).
func (m *Machine) Leftovers() int {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	return m.leftovers
}

// Close ends the retries of removals that left something; the agent's next start removes what
// is left (B86).
func (m *Machine) Close() { m.closeOnce.Do(func() { close(m.closing) }) }

// decide keeps a pair's outcome durably, then sends finished (B86).
func (m *Machine) decide(kept *pair, assign protocol.Assign, execution Execution) {
	held := protocol.Held{
		Run: assign.Run, Fence: assign.Fence, Outcome: &execution.Outcome, Digest: execution.Digest, LogBytes: execution.LogBytes,
		Stages: execution.Stages,
	}
	if err := m.options.Store.WriteOutcome(held); err != nil {
		m.report("runs.write_outcome", assign.Run, err) // finished goes all the same; a restart loses it
	}
	m.mutex.Lock()
	kept.state, kept.held = Decided, &held
	m.mutex.Unlock()
	if m.send(finished(held)) != nil {
		return // sent again at the next Deliver
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if kept.state == Decided {
		kept.state = Reported
		m.signalReported()
	}
}

// signalReported wakes a stop that waits for its verdicts to go out; the lock is held.
func (m *Machine) signalReported() {
	close(m.reported)
	m.reported = make(chan struct{})
}

// Fence is the self-fence (B85): every pair that executes stops at once and is abandoned until a
// leader takes the list in a hello.
func (m *Machine) Fence() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	for run, kept := range m.pairs {
		if kept.state == Preparing || kept.state == Running {
			kept.state = Abandoned
			kept.stop()
			m.abandoned[run] = kept.assign.Fence
		}
	}
}

// SummaryAgentStopped is the verdict of a run the agent's stop ended (B86).
const SummaryAgentStopped = "the agent stopped"

// Stop is the agent's stop (B86): it reports no free slot, starts nothing more, stops every
// executing pair, which reports `finished` errored "the agent stopped", removes and releases its
// sandbox, and returns once every execution ended and every verdict was settled, or ctx ended.
func (m *Machine) Stop(ctx context.Context) {
	m.mutex.Lock()
	m.stopped = true
	for _, kept := range m.pairs {
		if (kept.state == Preparing || kept.state == Running) && kept.stop != nil {
			kept.stop()
		}
	}
	capacity := m.capacity()
	m.mutex.Unlock()
	m.sendAll(capacity)
	ended := make(chan struct{})
	go func() {
		m.wait.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-ctx.Done():
		return
	}
	// The leader may drop a verdict it has not written when the connection ends (B86): the stop
	// waits until each is settled, one that found no connection going at the next Deliver.
	for {
		m.mutex.Lock()
		pending := slices.ContainsFunc(slices.Collect(maps.Values(m.pairs)), func(kept *pair) bool {
			return kept.state == Decided || kept.state == Reported
		})
		signal := m.reported
		m.mutex.Unlock()
		if !pending {
			return
		}
		select {
		case <-signal:
		case <-ctx.Done():
			return
		}
	}
}

// Holding says whether the agent holds a running run: it then dials at least every second (B82).
func (m *Machine) Holding() bool {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	for _, kept := range m.pairs {
		if kept.state == Preparing || kept.state == Running {
			return true
		}
	}
	return false
}

// Wait waits for every execution started to end, after a stop or a fence.
func (m *Machine) Wait() { m.wait.Wait() }

// occupied are the runs whose slots are taken; the lock is held.
func (m *Machine) occupied() []uuid.UUID {
	occupied := []uuid.UUID{}
	for _, run := range m.sortedRuns() {
		if m.pairs[run].occupies {
			occupied = append(occupied, run)
		}
	}
	for retired := range m.retiring {
		if retired.occupies {
			occupied = append(occupied, retired.assign.Run)
		}
	}
	return occupied
}

// capacity is the agent's count of its slots (B84); the lock is held.
func (m *Machine) capacity() protocol.CapacityReport {
	occupied := m.occupied()
	free := max(0, m.options.Runs-len(occupied))
	if m.stopped {
		free = 0
	}
	return protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: m.options.Runs, Free: free, SeenSeq: m.seenSeq, Occupied: occupied}
}

// capacityLocked is capacity, taking the lock.
func (m *Machine) capacityLocked() protocol.CapacityReport {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	return m.capacity()
}

// sortedRuns are the known runs in a fixed order; the lock is held.
func (m *Machine) sortedRuns() []uuid.UUID {
	runs := make([]uuid.UUID, 0, len(m.pairs))
	for run := range m.pairs {
		runs = append(runs, run)
	}
	sort.Slice(runs, func(left, right int) bool { return runs[left].String() < runs[right].String() })
	return runs
}

func finished(held protocol.Held) protocol.Finished {
	outcome := protocol.Outcome{}
	if held.Outcome != nil {
		outcome = *held.Outcome
	}
	return protocol.Finished{
		Type: protocol.TypeFinished, Run: held.Run, Fence: held.Fence, Outcome: outcome, Digest: held.Digest, LogBytes: held.LogBytes,
		Stages: held.Stages,
	}
}

// send writes a frame; without a connection it is lost, and what must not be is sent again at
// the next Deliver.
func (m *Machine) send(frame any) error { return m.options.Send(frame) }

func (m *Machine) sendAll(frames ...any) {
	for _, frame := range frames {
		if err := m.send(frame); err != nil {
			return
		}
	}
}

// report says on a wide event that a durable write of the agent failed.
func (m *Machine) report(name string, run uuid.UUID, err error) {
	we := wideevent.Begin(m.options.Emitter, name)
	we.UUID("run.id", run).Bool("degraded", true).Failure(err)
	we.Emit()
}
