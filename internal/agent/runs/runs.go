// Package runs is the agent's state machine of its assignments (design B83, B84, B85, B86): one
// pair per {run, fence}, from `received` through `preparing`, `running`, `decided` and `reported`
// to `settled`, or `stopping` for a pair settled before its end, or `rejected` for one whose image
// moved (B83), kept as a tombstone once settled or decided; the agent's slots and the capacity it reports; the outcomes and releases it keeps
// until the leader took them; and the runs it stopped for a lost leader (`abandoned`, B85).
// Executions go through Executor, which W8f's sandboxes implement. Every frame goes out through
// one ordered queue, filled with the transitions it reports.
package runs

import (
	"bytes"
	"cmp"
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
	"github.com/govengers/builder/internal/model"
)

// Pair names one assignment of a run: the run and its fence (B83).
type Pair struct {
	Assignment uuid.UUID
	Fence      int64
}

// State is a pair's place in its life (B83).
type State string

// The states of a pair (B83, B85).
const (
	Received  State = "received"
	Preparing State = "preparing"
	Running   State = "running"
	// Deciding is an execution that ended whose outcome is being kept durably (B86).
	Deciding State = "deciding"
	Decided  State = "decided"
	Reported State = "reported"
	Settled  State = "settled"
	Stopping State = "stopping"
	// Abandoned is a pair the self-fence stopped (B85), listed until the leader settles it.
	Abandoned State = "abandoned"
	// Rejected is a pair whose image moved (B83): it ran nothing, and its `stale` goes out until
	// the leader's next fence or settled takes it.
	Rejected State = "rejected"
)

// executes says whether a pair's execution runs or is about to.
func (s State) executes() bool { return s == Preparing || s == Running }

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
	// Load is the load on the command (B133), nil when it was not measured.
	Load json.RawMessage
	// UnitResults are a unit run's assignment's results (B123), nil for any other: kept in
	// units.json and sent just before the finished that names them. The producer keeps them JSON,
	// UTF-8 and within protocol.MaximumUnitResultsBytes, cutting optional detail with a notice (W11
	// slice 2): results the frame cannot carry turn the outcome errored here.
	UnitResults json.RawMessage
	// Unprepared, set when the sandbox could not be prepared, is where (the command never started);
	// Prepared says that a sandbox was prepared. Neither for a run that was stopped.
	Unprepared *model.Unprepared
	Prepared   bool
	// Stale, set when the runtime read another digest than the manifest's for one of its images
	// (B83), are the digests read by reference: nothing ran, the pair is rejected, not decided.
	Stale   map[string]string
	Release func(ctx context.Context) (Release, error)
}

// Release is a removed sandbox as `released` names it (B84).
type Release struct {
	Sandbox string
	Facts   json.RawMessage
}

// Store keeps, per pair, what the agent must not lose across its restart (B84, B86): a decided
// outcome until the pair is settled, and a sandbox's release until a capacity that reflects it was
// delivered. Every write is durable when it returns.
type Store interface {
	WriteOutcome(held protocol.Held) error
	RemoveOutcome(pair Pair) error
	Outcomes() ([]protocol.Held, error)
	// WriteUnitResults keeps a pair's results before its outcome names them (B123); UnitResults
	// reads them back; RemoveOutcome removes them with the outcome.
	WriteUnitResults(results protocol.UnitResults) error
	UnitResults(pair Pair) (protocol.UnitResults, error)
	WriteReleased(released protocol.Released) error
	RemoveReleased(pair Pair) error
	Releases() ([]protocol.Released, error)
}

// Options are a Machine's dependencies; Runs, Executor, Store, Send and Emitter are required. Runs
// is the agent's slots (RUNS_AT_ONCE); Send writes a frame on the connection that delivers, only
// if that connection's welcome named generation, failing otherwise. LogBytes, optional, answers
// how much of an executing pair's log the agent has (B86's hello); it is called under the
// machine's lock and must not call back into it. Backoff is the first wait before a durable write
// or a removal is tried again, 0.5 s when zero; it doubles to 30 s. Cleaning says the agent first
// removes what an earlier process left (B86): no free slot and no start until Cleaned.
//
// Follow and Settled, optional, are the log relay's (B89). Follow learns a pair whose log it
// copies: at the pair's start (restored false: the log appears after it and grows) and at Restore
// for each kept outcome (restored true: the log is final on disk; a file on disk alone proves
// nothing). Settled learns that the leader wants no more of a pair's log, and why. Both are
// called on a queue of their own, in the order of the machine's transitions, outside its lock, at
// most once per pair each, never tried again (a panic is said on a wide event): Follow(p) comes
// before Settled(p, _), and a pair that never started gets Settled alone. A run's next pair
// starts only once the Settled of its earlier pair has returned, so Settled may remove the run's
// log (its path is the run's, not the fence's) and must stay short. No hook runs after Close.
type Options struct {
	Runs     int
	Executor Executor
	Store    Store
	Send     func(generation int64, frame any) error
	Emitter  wideevent.Emitter
	Now      func() time.Time
	LogBytes func(pair Pair) int64
	Backoff  time.Duration
	Cleaning bool
	Follow   func(pair Pair, restored bool)
	Settled  func(pair Pair, why Ending)
	// Withhold is how long no slot is offered after sandboxes that could not be prepared, at first
	// (health.go); 0 for withholdFirst.
	Withhold time.Duration
}

// Ending is why the leader wants no more of a pair's log (B89).
type Ending int

// The endings of a pair's log.
const (
	// EndSettled is the leader's settled: a cancelled run's tail and logEnd are still owed.
	EndSettled Ending = iota + 1
	// EndRetired is a higher fence of the run taking over: the run's log path is the new pair's
	// next.
	EndRetired
	// EndAbandoned is a welcome that took the pair's abandonment (B85): the leader errs it.
	EndAbandoned
)

// SummaryAgentStopped is the verdict of a run the agent's stop ended (B86).
const SummaryAgentStopped = "the agent stopped"

// The backoff of a durable write or a removal that failed (B66, B86).
const (
	backoffFirst = 500 * time.Millisecond
	backoffCap   = 30 * time.Second
)

// Machine is the agent's state of its assignments.
type Machine struct {
	options Options

	mutex sync.Mutex
	pairs map[Pair]*pair
	// aging says that the welcome's leader has standbys (it sent a FenceSeconds, B85): an
	// assignment's wait here then counts into its age.
	aging bool
	// newest is the highest fence known per run: a lower one's assign is dropped (B83).
	newest map[uuid.UUID]int64
	// seenSeq is the highest assign sequence of the current generation processed (B84).
	seenSeq int64
	// abandoned are the pairs the self-fence stopped, listed in every hello until a settled names
	// them or a higher fence replaces them (B85); fences counts the self-fences, which orders them.
	// hello is the list the last hello carried.
	abandoned map[Pair]abandonment
	fences    int
	hello     []Pair
	// fenced holds every start until a welcome restores the leader's authority (B85).
	fenced bool
	// stopped is the agent's stop (B86): no free slot, nothing starts.
	stopped bool
	// cleaning is the removal of an earlier process's leftovers (B86): no free slot, nothing starts.
	cleaning bool
	// draining is the agent taken out of service: it has no slot, and ends what it holds. drainedBy
	// is the generation of the connection whose leader said that no assignment comes any more, 0
	// for none.
	draining  bool
	drainedBy int64
	// noRoom is the agent short of disk space: it has no free slot, and what it holds goes on.
	noRoom bool
	// health holds the slots back after sandboxes that could not be prepared.
	health health
	// releases are the kept releases not yet reflected by a delivered capacity (B84).
	releases map[Pair]protocol.Released
	// removals are the store's removals, done in order outside the lock and retried until they
	// succeed; removalsWake wakes their worker.
	removals     []removal
	removalsWake chan struct{}
	// hooks are the relay's calls, in order, on their own worker: never behind a store removal
	// that keeps failing, never tried again; hooking is one that runs now.
	hooks     []hook
	hooksWake chan struct{}
	hooking   bool
	// outbox is the ordered queue of frames; generation is the last welcome's: what an older
	// connection queued is dropped, and Send refuses a frame of another generation (B84).
	outbox     []outgoing
	outboxWake chan struct{}
	// sending is a frame the sender took and writes now.
	sending    bool
	generation int64
	// changed is closed and replaced at every settle and every frame written, for a stop that waits
	// for its verdicts and a flush that waits for its frames.
	changed   chan struct{}
	leftovers int
	closing   chan struct{}
	// afterClose calls f once Close was called and answers its deregistration (context.AfterFunc
	// on a context Close cancels); endClose cancels that context.
	afterClose func(f func()) (stop func() bool)
	endClose   context.CancelFunc
	closeOnce  sync.Once
	wait       sync.WaitGroup
}

// pair is one {run, fence}.
type pair struct {
	assign    protocol.Assign
	received  time.Time // when its assign came under a leader that counts ages, else zero
	state     State
	stop      context.CancelFunc
	occupies  bool // from its assignment until its sandbox's release (B84)
	executing bool // from its start until its sandbox's release
	held      *protocol.Held
	results   *protocol.UnitResults // the results held names, sent just before its finished (B123)
	stale     *protocol.Stale       // a rejected pair's refusal (B83)
	started   bool                  // its execution told the sandbox's start
	told      bool                  // Settled learned the pair: once, whatever its state then
	settling  bool                  // its Settled is queued or running: the run's next pair waits for its return
}

// removal is a durable removal of the store, done outside the machine's lock.
type removal struct {
	name   string
	key    Pair
	remove func(key Pair) error
}

// outgoing is a frame in the queue, with what its delivery acknowledges.
type outgoing struct {
	frame      any
	generation int64
	sent       func() // called under the lock once it was written
}

// New checks the options and starts the queue's sender, which Close ends.
func New(options Options) (*Machine, error) {
	if options.Runs < 0 || options.Executor == nil || options.Store == nil || options.Send == nil || options.Emitter == nil {
		return nil, errors.New("runs: Runs, the Executor, the Store, Send and the Emitter are required")
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.Backoff <= 0 {
		options.Backoff = backoffFirst
	}
	machine := &Machine{
		options: options, pairs: map[Pair]*pair{}, newest: map[uuid.UUID]int64{}, abandoned: map[Pair]abandonment{}, cleaning: options.Cleaning,
		releases: map[Pair]protocol.Released{}, outboxWake: make(chan struct{}, 1), removalsWake: make(chan struct{}, 1), hooksWake: make(chan struct{}, 1), changed: make(chan struct{}), closing: make(chan struct{}),
	}
	closed, endClose := context.WithCancel(context.Background())
	machine.afterClose = func(f func()) func() bool { return context.AfterFunc(closed, f) }
	machine.endClose = endClose
	machine.wait.Go(machine.deliverQueue)
	machine.wait.Go(machine.removeQueue)
	machine.wait.Go(machine.hookQueue)
	return machine, nil
}

// Restore takes what the store kept from before a restart (B86), per pair: each kept outcome is a
// decided pair, held in the hello and reported again; each kept release is sent again.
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
		m.newest[held.Assignment] = max(m.newest[held.Assignment], held.Fence)
	}
	for _, released := range releases {
		m.releases[Pair{Assignment: released.Assignment, Fence: released.Fence}] = released
		m.newest[released.Assignment] = max(m.newest[released.Assignment], released.Fence)
	}
	for _, held := range outcomes {
		key := Pair{Assignment: held.Assignment, Fence: held.Fence}
		if held.Fence < m.newest[held.Assignment] {
			// a higher fence replaced it: never reported again
			m.removeOutcome(key)
			continue
		}
		results, kept := m.keptResults(held)
		if !kept { // its results are gone: the leader ends the assignment as at a restart (B86, B123)
			m.removeOutcome(key)
			continue
		}
		m.pairs[key] = &pair{assign: protocol.Assign{Assignment: held.Assignment, Fence: held.Fence}, state: Decided, held: &held, results: results}
		m.tellFollow(key, true)
	}
	return nil
}

// keptResults reads the results a kept outcome names (B123): nil for an outcome that names none,
// and not kept when units.json is gone or holds other results, said on a wide event. The lock is
// held; the store is read under it only at Restore, before anything runs.
func (m *Machine) keptResults(held protocol.Held) (*protocol.UnitResults, bool) {
	if held.UnitResults == nil {
		return nil, true
	}
	key := Pair{Assignment: held.Assignment, Fence: held.Fence}
	results, err := m.options.Store.UnitResults(key)
	if err == nil && (results.Assignment != held.Assignment || results.Fence != held.Fence ||
		protocol.ReferenceOf(results.Results) != *held.UnitResults) {
		err = errors.New("units.json holds other results than the outcome names")
	}
	if err != nil {
		m.report("runs.unit_results_lost", key, err)
		return nil, false
	}
	return &results, true
}

// Hello is the agent's hello as its state stands (B82, B86): its slots with none free, the runs
// whose slots it occupies, the runs it holds an outcome or an execution of (with the log it has),
// the runs it abandoned. The welcome of this hello ends their logs.
func (m *Machine) Hello(session uuid.UUID, version string, limits protocol.Limits) protocol.Hello {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	hello := protocol.Hello{
		Type: protocol.TypeHello, Session: session, Version: version, Limits: limits, Capacity: protocol.Capacity{Runs: m.slots(), Draining: m.draining, NoRoom: m.noRoom, Unprepared: m.health.reason},
		Occupied: m.occupied(), Holding: []json.RawMessage{}, Abandoned: []protocol.AssignmentFence{},
		Capabilities: []string{protocol.CapabilityPartFiles},
	}
	for _, key := range m.sortedPairs() {
		kept := m.pairs[key]
		switch {
		case kept.held != nil && (kept.state == Decided || kept.state == Reported):
			hello.Holding = append(hello.Holding, encode(*kept.held))
		case kept.state == Rejected: // held without an outcome: its stale goes again at Deliver
			hello.Holding = append(hello.Holding, encode(protocol.Held{Assignment: key.Assignment, Fence: key.Fence}))
		case kept.state.executes():
			held := protocol.Held{Assignment: key.Assignment, Fence: key.Fence}
			if m.options.LogBytes != nil {
				held.LogBytes = m.options.LogBytes(key)
			}
			hello.Holding = append(hello.Holding, encode(held))
		}
	}
	m.hello = slices.Collect(maps.Keys(m.abandoned))
	sort.Slice(m.hello, func(left, right int) bool { return less(m.hello[left], m.hello[right]) })
	for _, key := range m.hello {
		hello.Abandoned = append(hello.Abandoned, protocol.AssignmentFence{Assignment: key.Assignment, Fence: key.Fence})
	}
	return hello
}

func encode(held protocol.Held) json.RawMessage {
	data, err := json.Marshal(held)
	if err != nil {
		panic(fmt.Sprintf("runs: a held run does not encode: %v", err)) // fixed fields only
	}
	return data
}

// Welcomed takes a new generation's welcome (B82, B83, B85): its sequences start again, what an
// older connection queued goes, the leader wants no more of the logs of the abandonments the hello
// listed (they stay listed: a welcome does not say that their end is written, B85), its authority
// is back, and each delivered assignment is taken as an assign.
// Nothing is sent before the connection delivers (Deliver).
func (m *Machine) Welcomed(welcome protocol.Welcome) {
	m.mutex.Lock()
	m.generation = welcome.Generation
	m.aging = welcome.FenceSeconds > 0
	m.outbox = nil
	m.seenSeq = 0
	for _, key := range m.hello {
		listed, found := m.abandoned[key]
		if !found {
			continue // a settled took it meanwhile
		}
		listed.welcomed = true
		m.abandoned[key] = listed
		if kept, found := m.pairs[key]; found {
			m.tellSettled(key, kept, EndAbandoned)
		}
	}
	m.hello = nil
	m.boundAbandoned()
	m.fenced = false
	m.mutex.Unlock()
	for _, assign := range welcome.Assignments {
		m.assign(assign, false)
	}
}

// abandonment is a pair's place in the list: the self-fence that gave it up, and whether a welcome
// has taken a hello that listed it, which alone lets the bound drop it.
type abandonment struct {
	fence    int
	welcomed bool
}

// maximumTaken bounds the abandoned pairs that a welcome has taken and that stay listed: each
// costs the leader one read inside the welcome.
const maximumTaken = 64

// boundAbandoned drops the oldest of those beyond the bound, never one that no welcome has seen.
// The pairs of one self-fence are as old as their assignments, whose ids are UUIDv7. The lock is
// held.
func (m *Machine) boundAbandoned() {
	var taken []Pair
	for key, listed := range m.abandoned {
		if listed.welcomed {
			taken = append(taken, key)
		}
	}
	if len(taken) <= maximumTaken {
		return
	}
	slices.SortFunc(taken, func(left, right Pair) int {
		return cmp.Or(cmp.Compare(m.abandoned[left].fence, m.abandoned[right].fence), bytes.Compare(left.Assignment[:], right.Assignment[:]))
	})
	dropped := taken[:len(taken)-maximumTaken]
	for _, key := range dropped {
		delete(m.abandoned, key)
	}
	we := wideevent.Begin(m.options.Emitter, "runs.abandoned_dropped")
	we.Int("runs.dropped", len(dropped)).Bool("degraded", true).Success()
	we.Emit()
}

// Deliver queues, on a connection that just began to deliver, what the leader must hear again
// (B83, B84, B86): every finished not settled and every stale, every kept release, then the starts
// and the capacity.
func (m *Machine) Deliver() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	for _, key := range m.sortedPairs() {
		kept := m.pairs[key]
		switch {
		case kept.held != nil && (kept.state == Decided || kept.state == Reported):
			m.enqueueFinished(kept)
		case kept.state == Rejected:
			m.enqueue(*kept.stale, nil)
		}
	}
	m.enqueueReleases()
	m.startWaiting()
	m.enqueueCapacity()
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
		m.assign(assign, true)
	case protocol.TypeSettled:
		var settled protocol.Settled
		if err := protocol.Decode(data, &settled); err != nil {
			return err
		}
		m.settle(settled)
	case protocol.TypeDrained:
		var drained protocol.Drained
		if err := protocol.Decode(data, &drained); err != nil {
			return err
		}
		m.mutex.Lock()
		defer m.mutex.Unlock()
		m.drainedBy = m.generation
		m.signalChanged()
	}
	return nil
}

// assign takes an assign (B83, B84): a lower fence than the run's newest is dropped; the newest
// fence's pair starts nothing again (decided or reported: finished goes again; rejected: stale
// goes again); a higher fence
// stops the run's older pairs, which keep their slots until their releases, and is received: it
// occupies its slot from now on and starts when no more than Runs execute. The capacity that
// acknowledges its sequence goes after the starts it allows.
func (m *Machine) assign(assign protocol.Assign, report bool) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.seenSeq = max(m.seenSeq, assign.Seq)
	key := Pair{Assignment: assign.Assignment, Fence: assign.Fence}
	newest, known := m.newest[assign.Assignment]
	switch {
	case known && assign.Fence < newest:
		// an older assignment of the run: dropped
	case known && assign.Fence == newest:
		kept, found := m.pairs[key]
		switch {
		case !found:
		case kept.held != nil && (kept.state == Decided || kept.state == Reported):
			m.enqueueFinished(kept)
		case kept.state == Rejected:
			m.enqueue(*kept.stale, nil)
		}
	default:
		for older, kept := range m.pairs {
			if older.Assignment == assign.Assignment {
				m.retire(older, kept)
			}
		}
		m.newest[assign.Assignment] = assign.Fence
		kept := &pair{assign: assign, state: Received, occupies: true}
		m.health.take(Pair{Assignment: assign.Assignment, Fence: assign.Fence})
		if m.aging {
			kept.received = m.options.Now()
		}
		m.pairs[key] = kept
	}
	if report {
		m.startWaiting()
		m.enqueueCapacity()
	}
}

// retire ends an older pair of a run a higher fence replaced: one received never ran and frees
// its slot; one that executes stops; a decided one's outcome goes, never reported again. Every
// one that occupies its slot keeps it until its release. The lock is held.
func (m *Machine) retire(key Pair, kept *pair) {
	delete(m.abandoned, key) // a higher fence: the leader ended this one first
	m.tellSettled(key, kept, EndRetired)
	switch kept.state {
	case Received:
		kept.state, kept.occupies = Settled, false
		m.health.dropProbe(key)
	case Preparing, Running:
		kept.state = Stopping
		kept.stop()
	case Deciding:
		kept.state = Stopping // its outcome, once kept, is removed
	case Decided, Reported:
		kept.state = Settled
		m.removeOutcome(key)
	case Rejected:
		kept.state = Settled // nothing kept: its slot goes with its release
	case Settled, Stopping, Abandoned:
		// already ended: its slot goes with its release
	}
}

// settle takes a settled (B83, B86): a received pair never ran; an executing or deciding one stops
// and reports nothing; a decided or reported one is a tombstone, its kept outcome removed. A
// release is not the settled's business: it goes with a delivered capacity (B84).
func (m *Machine) settle(settled protocol.Settled) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	maps.DeleteFunc(m.abandoned, func(key Pair, _ abandonment) bool {
		return key.Assignment == settled.Assignment && (settled.Fence == 0 || key.Fence == settled.Fence)
	})
	for key, kept := range m.pairs {
		if key.Assignment != settled.Assignment || (settled.Fence != 0 && key.Fence != settled.Fence) {
			continue
		}
		m.tellSettled(key, kept, EndSettled) // queued before its outcome's removal; an agent ending between them leaves an orphan log, the next start's sweep (B89)
		switch kept.state {
		case Received:
			kept.state, kept.occupies = Settled, false
			m.health.dropProbe(key)
			m.enqueueCapacity()
		case Preparing, Running:
			kept.state = Stopping
			kept.stop()
		case Deciding:
			kept.state = Stopping
		case Decided, Reported:
			kept.state = Settled
			m.removeOutcome(key)
		case Rejected:
			kept.state = Settled
		case Settled, Stopping, Abandoned:
			// already ended: Settled learned it above, if it had not yet
		}
	}
	m.signalChanged()
}

// tellFollow queues Follow's call for a pair whose log the relay copies; the lock is held.
func (m *Machine) tellFollow(key Pair, restored bool) {
	if follow := m.options.Follow; follow != nil {
		m.tell("runs.follow", key, func() { follow(key, restored) }, nil)
	}
}

// tellSettled queues Settled's call for a pair whose log the leader wants no more of (its settled,
// a higher fence taking over, a welcome that took its abandonment), once per pair, whatever its
// state then; the lock is held.
func (m *Machine) tellSettled(key Pair, kept *pair, why Ending) {
	settled := m.options.Settled
	if settled == nil || kept.told {
		return
	}
	kept.told, kept.settling = true, true // the run's next pair waits for its return
	m.tell("runs.settled", key, func() { settled(key, why) }, func() {
		kept.settling = false
		m.startWaiting()
	})
}

// hook is one call of the relay's hooks: call runs outside the machine's lock, then done, if
// any, under it.
type hook struct {
	name string
	key  Pair
	call func()
	done func()
}

// tell queues a hook on the hooks' worker; the lock is held.
func (m *Machine) tell(name string, key Pair, call func(), done func()) {
	m.hooks = append(m.hooks, hook{name: name, key: key, call: call, done: done})
	select {
	case m.hooksWake <- struct{}{}:
	default:
	}
}

// hookQueue calls the queued hooks in order until Close; a hook queued then is never called. A
// panic of one is said on a wide event and not tried again.
func (m *Machine) hookQueue() {
	for {
		select {
		case <-m.hooksWake:
		case <-m.closing:
			return
		}
		for {
			m.mutex.Lock()
			if len(m.hooks) == 0 {
				m.mutex.Unlock()
				break
			}
			next := m.hooks[0]
			m.hooks = m.hooks[1:]
			m.hooking = true
			m.mutex.Unlock()
			select {
			case <-m.closing:
				m.mutex.Lock()
				m.hooking = false
				m.signalChanged()
				m.mutex.Unlock()
				return
			default:
			}
			m.call(next)
			m.mutex.Lock()
			m.hooking = false
			if next.done != nil {
				next.done()
			}
			m.signalChanged()
			m.mutex.Unlock()
		}
	}
}

// call runs a hook, its panic said on a wide event.
func (m *Machine) call(next hook) {
	defer func() {
		if recovered := recover(); recovered != nil {
			m.report(next.name, next.key, fmt.Errorf("panicked: %v", recovered))
		}
	}()
	next.call()
}

// startWaiting starts received pairs, lowest sequence first, while fewer than Runs execute and the
// agent is neither fenced nor stopped; the lock is held. A pair waits while an older fence of its
// run still executes or releases: one run has one log and one directory (B89).
func (m *Machine) startWaiting() {
	if m.fenced || m.stopped || m.cleaning {
		return
	}
	var waiting []*pair
	busy := map[uuid.UUID]bool{}
	executing := 0
	for _, kept := range m.pairs {
		if kept.state == Received {
			waiting = append(waiting, kept)
		}
		if kept.executing {
			busy[kept.assign.Assignment] = true
			executing++
		}
		if kept.settling {
			busy[kept.assign.Assignment] = true // the relay may still be removing the run's log (B89)
		}
	}
	sort.Slice(waiting, func(left, right int) bool { return waiting[left].assign.Seq < waiting[right].assign.Seq })
	for _, kept := range waiting {
		if executing >= m.options.Runs {
			return
		}
		if busy[kept.assign.Assignment] {
			continue
		}
		m.start(kept)
		busy[kept.assign.Assignment] = true
		executing++
	}
}

// start runs a pair's execution; the lock is held.
func (m *Machine) start(kept *pair) {
	ctx, cancel := context.WithCancel(context.Background())
	kept.state, kept.stop, kept.executing = Preparing, cancel, true
	assign := kept.assign
	// the record's clock runs while the assign waits here too
	if !kept.received.IsZero() {
		assign.AssignedSeconds += int64(m.options.Now().Sub(kept.received) / time.Second)
	}
	m.tellFollow(Pair{Assignment: assign.Assignment, Fence: assign.Fence}, false)
	m.enqueue(protocol.AssignmentEvent{Type: protocol.TypeAccepted, Assignment: assign.Assignment, Fence: assign.Fence, Sandbox: "cold", At: m.options.Now()}, nil)
	m.wait.Go(func() {
		defer cancel()
		execution := m.options.Executor.Execute(ctx, assign, func(startedAt time.Time) {
			m.mutex.Lock()
			defer m.mutex.Unlock()
			kept.started = true
			m.prepared()
			if kept.state == Preparing {
				kept.state = Running
				m.enqueue(protocol.AssignmentEvent{Type: protocol.TypeStarted, Assignment: assign.Assignment, Fence: assign.Fence, At: startedAt}, nil)
			}
		})
		m.ended(kept, execution)
	})
}

// ended takes an execution's end (B86): a pair still executing is decided, its outcome kept durably
// before finished is queued, or rejected with its stale when its image moved (B83); a stopped or
// abandoned one reports nothing. Then the sandbox goes,
// its release is kept and sent, and its slot frees (B84).
func (m *Machine) ended(kept *pair, execution Execution) {
	m.mutex.Lock()
	m.judgeHealth(kept, execution)
	decide := kept.state.executes()
	switch {
	case decide && m.stopped:
		// the agent's stop ended it: its verdict says so, whatever the executor saw (B86)
		kept.state = Deciding
		execution.Outcome, execution.Unprepared = protocol.Outcome{Verdict: "errored", Summary: SummaryAgentStopped}, nil
	case decide && execution.Stale != nil:
		// B83: it ran nothing; the leader assigns it again with the digests read, or ends it
		decide = false
		kept.state = Rejected
		kept.stale = &protocol.Stale{Type: protocol.TypeStale, Assignment: kept.assign.Assignment, Fence: kept.assign.Fence, Digests: execution.Stale}
		m.enqueue(*kept.stale, nil)
	case decide:
		kept.state = Deciding
	}
	m.mutex.Unlock()
	if decide && !m.decide(kept, execution) {
		return // the agent closed while the outcome could not be kept: nothing is reported
	}
	release, removed := m.release(kept, execution)
	if !removed {
		return // the agent closed: the leftover stays, and its next start removes it (B86)
	}
	assign := kept.assign
	released := protocol.Released{Type: protocol.TypeReleased, Assignment: assign.Assignment, Fence: assign.Fence, Sandbox: release.Sandbox, Facts: release.Facts}
	if !m.retry("runs.write_released", Pair{Assignment: assign.Assignment, Fence: assign.Fence}, func() error { return m.options.Store.WriteReleased(released) }) {
		return
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	kept.occupies, kept.executing = false, false
	if kept.state == Stopping {
		kept.state = Settled
	}
	m.releases[Pair{Assignment: assign.Assignment, Fence: assign.Fence}] = released
	m.enqueueReleases()
	m.startWaiting()
	m.enqueueCapacity()
	m.signalChanged()
}

// decide keeps a pair's outcome durably, again with backoff while the write fails, and only then
// queues finished (B86). A pair settled or retired meanwhile reports nothing and its kept
// outcome goes. It answers false when the agent closed first.
func (m *Machine) decide(kept *pair, execution Execution) bool {
	assign := kept.assign
	key := Pair{Assignment: assign.Assignment, Fence: assign.Fence}
	held := protocol.Held{
		Assignment: assign.Assignment, Fence: assign.Fence, Outcome: &execution.Outcome, Digest: execution.Digest, LogBytes: execution.LogBytes,
		Stages: execution.Stages, Load: execution.Load, Unprepared: execution.Unprepared,
	}
	results, ok := m.keepResults(key, assign.Kind, &held, execution.UnitResults)
	if !ok {
		return false
	}
	if !m.retry("runs.write_outcome", key, func() error { return m.options.Store.WriteOutcome(held) }) {
		return false
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if kept.state != Deciding {
		m.removeOutcome(key) // superseded: never sent again
		return true
	}
	kept.state, kept.held, kept.results = Decided, &held, results
	m.enqueueFinished(kept)
	return true
}

// keepResults writes an execution's results durably before its outcome names them (B123); none is
// nil. Results the frame cannot carry make the outcome errored, without results. False when the
// agent closed first.
func (m *Machine) keepResults(key Pair, kind string, held *protocol.Held, raw json.RawMessage) (*protocol.UnitResults, bool) {
	if raw == nil {
		return nil, true
	}
	results, reference, err := protocol.NewUnitResults(key.Assignment, key.Fence, raw)
	if err != nil {
		m.report("runs.unit_results", key, err)
		held.Outcome = &protocol.Outcome{Verdict: "errored", Summary: summaryResultsUnsent(kind, err)}
		return nil, true
	}
	if !m.retry("runs.write_unit_results", key, func() error { return m.options.Store.WriteUnitResults(results) }) {
		return nil, false
	}
	held.UnitResults = &reference
	return &results, true
}

// summaryResultsUnsent is the verdict of an assignment whose results the frame cannot carry (B123),
// naming its kind (a build's, a unit's) and err's cause.
func summaryResultsUnsent(kind string, err error) string {
	whose := "the assignment's"
	switch kind {
	case protocol.KindBuild:
		whose = "the build's"
	case protocol.KindUnit:
		whose = "the unit's"
	}
	prefix := whose + " results could not be reported: "
	switch {
	case errors.Is(err, protocol.ErrResultsTooLarge):
		return prefix + fmt.Sprintf("they exceed the frame's bound of %d bytes", protocol.MaximumUnitResultsBytes)
	case errors.Is(err, protocol.ErrResultsNotUTF8):
		return prefix + "they are not UTF-8"
	case errors.Is(err, protocol.ErrResultsNotJSON):
		return prefix + "they are not JSON"
	default:
		return prefix + "the frame cannot carry them"
	}
}

// release removes an execution's sandbox, again with backoff while something is left: the pair's
// slot stays occupied and the agent counts a leftover meanwhile (B84, B86, B90). It answers false
// when the agent closed first.
func (m *Machine) release(kept *pair, execution Execution) (Release, bool) {
	if execution.Release == nil {
		return Release{}, true
	}
	// The removal's context ends with the machine (Close), so no removal outlives it.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer m.afterClose(cancel)()
	var release Release
	counted := false
	removed := m.retry("runs.leftover", Pair{Assignment: kept.assign.Assignment, Fence: kept.assign.Fence}, func() error {
		var err error
		release, err = execution.Release(ctx)
		if err != nil && !counted {
			counted = true
			m.leftover(1)
		}
		return err
	})
	if counted && removed {
		m.leftover(-1)
	}
	return release, removed
}

// retry runs work until it succeeds, with backoff from Backoff to 30 s, saying each failure on a
// wide event; false when the agent closed first.
func (m *Machine) retry(name string, key Pair, work func() error) bool {
	wait := m.options.Backoff
	for {
		err := work()
		if err == nil {
			return true
		}
		m.report(name, key, err)
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-m.closing:
			timer.Stop()
			return false
		}
		wait = min(2*wait, backoffCap)
	}
}

// leftover counts a sandbox whose removal left something.
func (m *Machine) leftover(delta int) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.leftovers += delta
}

// AwaitExecutions waits until every execution ended, its sandbox removed, or answers ctx's end.
func (m *Machine) AwaitExecutions(ctx context.Context) error {
	for {
		m.mutex.Lock()
		executing := m.anyPair(func(kept *pair) bool { return kept.executing })
		changed := m.changed
		m.mutex.Unlock()
		if !executing {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Leftovers is how many sandboxes are left that the agent keeps removing: it is not ready
// meanwhile (B86, B101).
func (m *Machine) Leftovers() int {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	return m.leftovers
}

// Fence is the self-fence (B85): every pair that executes or waits to stops at once and is
// abandoned, and nothing starts until a welcome restores the leader's authority. A pair whose
// execution ended keeps its outcome: the leader's guarded write takes it or answers settled.
func (m *Machine) Fence() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.fenced = true
	m.fences++
	m.drainedBy = 0 // another leader is asked again
	for key, kept := range m.pairs {
		switch {
		case kept.state == Received:
			kept.state, kept.occupies = Abandoned, false
			m.abandoned[key] = abandonment{fence: m.fences}
			m.health.dropProbe(key)
		case kept.state.executes():
			kept.state = Abandoned
			kept.stop()
			m.abandoned[key] = abandonment{fence: m.fences}
		}
	}
	m.signalChanged() // a waiting pair ran nothing: a drain waits for it no longer
}

// Stop is the agent's stop (B86): it reports no free slot, starts nothing more, stops every
// executing pair, which reports `finished` errored "the agent stopped", removes and releases its
// sandbox, and returns once every execution ended and the leader settled every verdict (one it had
// not written would be dropped with the connection), or ctx ended. Frames may still be queued
// after it returns (a late removal, a fenced execution's end, a reconnect's Deliver, a delayed
// `started`): `finished` and `released` are backed by the store and sent again by the next start,
// `capacity` is counted anew there, and `accepted` and `started` are best-effort telemetry.
func (m *Machine) Stop(ctx context.Context) {
	m.mutex.Lock()
	m.stopped = true
	for _, kept := range m.pairs {
		if kept.state.executes() {
			kept.stop()
		}
	}
	m.enqueueCapacity()
	m.mutex.Unlock()
	for {
		m.mutex.Lock()
		pending := m.anyPair((*pair).unfinished)
		changed := m.changed
		m.mutex.Unlock()
		if !pending {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}

// SetNoRoom says whether the agent is short of disk space: it reports no free slot meanwhile. A
// run under way is not touched, and an assignment already on its way is still executed.
func (m *Machine) SetNoRoom(noRoom bool) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.noRoom == noRoom {
		return
	}
	m.noRoom = noRoom
	m.enqueueCapacity()
}

// Drain takes the agent out of service without ending a run: it reports no slot from now on and
// says that it drains. An assignment already on its way is still executed.
func (m *Machine) Drain() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.draining = true
	m.enqueueCapacity()
}

// Drained returns once the drained machine ends without losing anything, or with ctx's error: its
// socket is connected, the leader of the present connection said that no assignment comes any more,
// and it holds none, no execution and no verdict to settle, nor one refused for its image that
// waits for its next fence.
func (m *Machine) Drained(ctx context.Context, connected func() bool) error {
	for {
		m.mutex.Lock()
		// the connection and its generation are read under one hold of the lock: a reconnect's
		// welcome waits for it, so an answer of an earlier connection never counts for this one
		answered := m.drainedBy != 0 && m.drainedBy == m.generation && connected()
		held := m.anyPair(func(kept *pair) bool { return kept.state == Received || kept.state == Rejected || kept.unfinished() })
		changed := m.changed
		m.mutex.Unlock()
		if answered && !held {
			return ctx.Err() // a drain cut short is none, however far it was
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// anyPair says whether a kept pair matches; the lock is held.
func (m *Machine) anyPair(match func(*pair) bool) bool {
	return slices.ContainsFunc(slices.Collect(maps.Values(m.pairs)), match)
}

// unfinished says whether the pair's execution has not ended or the leader has not settled its
// verdict.
func (p *pair) unfinished() bool {
	return p.executing || p.state == Deciding || p.state == Decided || p.state == Reported
}

// Cleaned ends the removal of an earlier process's leftovers (B86): the agent's slots are free to
// count, its waiting pairs start, and its capacity says so.
func (m *Machine) Cleaned() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if !m.cleaning {
		return
	}
	m.cleaning = false
	m.startWaiting()
	m.enqueueCapacity()
}

// Flush waits until every queued frame was written or dropped with its connection and every queued
// hook of the relay has run, or ctx ended: after a stop, the last `finished`, `released` and
// `capacity` go out before the socket closes as far as the deadline allows, and the relay has
// learned all the stop changed before it is flushed; what does not go out is kept in the store
// for the next start (B84, B86, B89).
func (m *Machine) Flush(ctx context.Context) {
	for {
		m.mutex.Lock()
		pending := len(m.outbox) > 0 || m.sending || len(m.hooks) > 0 || m.hooking
		changed := m.changed
		m.mutex.Unlock()
		if !pending {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}

// Holds says whether the machine holds a pair of run, in any state: its log is the relay's or a
// pair's to come, never an orphan's (B89).
func (m *Machine) Holds(run uuid.UUID) bool {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	return slices.ContainsFunc(slices.Collect(maps.Keys(m.pairs)), func(key Pair) bool { return key.Assignment == run })
}

// HoldsPair says whether the machine holds the pair, in any state: its objects' pin is its own
// (B92).
func (m *Machine) HoldsPair(pair Pair) bool {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	_, held := m.pairs[pair]
	return held
}

// Holding says whether the agent holds a running run: it then dials at least every second (B82).
func (m *Machine) Holding() bool {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	return slices.ContainsFunc(slices.Collect(maps.Values(m.pairs)), func(kept *pair) bool { return kept.state.executes() })
}

// Close ends the queue's sender, the store's removals, the retries of durable writes and
// removals and the context of every sandbox's removal in flight; the agent's next start takes
// what is left (B86). It cancels no execution: Stop or Fence first, then Close, then Wait.
func (m *Machine) Close() {
	m.closeOnce.Do(func() {
		m.mutex.Lock()
		m.health.stop()
		m.mutex.Unlock()
		close(m.closing)
		m.endClose()
	})
}

// Wait waits for every execution and the queue's sender to end; Close or a stop ends them.
func (m *Machine) Wait() { m.wait.Wait() }

// enqueueFinished queues a decided pair's finished; once written, the pair is reported. The lock
// is held.
func (m *Machine) enqueueFinished(kept *pair) {
	if kept.results != nil {
		m.enqueue(*kept.results, nil) // just before the finished that names them (B123)
	}
	m.enqueue(finished(*kept.held), func() {
		if kept.state == Decided {
			kept.state = Reported
		}
	})
}

// enqueueReleases queues every kept release; the lock is held. A capacity queued after them and
// delivered acknowledges them (B84).
func (m *Machine) enqueueReleases() {
	for _, key := range slices.SortedFunc(maps.Keys(m.releases), func(left, right Pair) int {
		if less(left, right) {
			return -1
		}
		return 1
	}) {
		m.enqueue(m.releases[key], nil)
	}
}

// enqueueCapacity queues the agent's count of its slots as it stands (B84); the lock is held.
// Once it is written on a delivering connection, the releases it reflects are dropped.
func (m *Machine) enqueueCapacity() {
	occupied := m.occupied()
	// occupied reports the truth and may exceed Runs when the leader over-assigns; free clamps at 0
	free := max(0, m.slots()-len(occupied))
	if m.stopped || m.cleaning || m.noRoom {
		free = 0
	}
	free = m.health.free(free)
	reflected := slices.Collect(maps.Keys(m.releases))
	m.enqueue(protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: m.slots(), Free: free, SeenSeq: m.seenSeq, Occupied: occupied, Draining: m.draining, NoRoom: m.noRoom, Unprepared: m.health.reason}, func() {
		for _, key := range reflected {
			delete(m.releases, key)
			m.enqueueRemoval(removal{name: "runs.remove_released", key: key, remove: m.options.Store.RemoveReleased})
		}
	})
}

// slots is how many runs the agent takes at once, none once it drains; the lock is held.
func (m *Machine) slots() int {
	if m.draining {
		return 0
	}
	return m.options.Runs
}

// removeOutcome removes a pair's kept outcome; the lock is held.
func (m *Machine) removeOutcome(key Pair) {
	m.enqueueRemoval(removal{name: "runs.remove_outcome", key: key, remove: m.options.Store.RemoveOutcome})
}

// enqueueRemoval queues a removal of the store; the lock is held.
func (m *Machine) enqueueRemoval(next removal) {
	m.removals = append(m.removals, next)
	select {
	case m.removalsWake <- struct{}{}:
	default:
	}
}

// removeQueue does the store's removals in order until Close, each tried again while it fails: a
// stalled removal holds neither the fence nor the stop. One the agent's end interrupts is done
// again after its restart, from the store (B84, B86).
func (m *Machine) removeQueue() {
	for {
		select {
		case <-m.removalsWake:
		case <-m.closing:
			return
		}
		for {
			m.mutex.Lock()
			if len(m.removals) == 0 {
				m.mutex.Unlock()
				break
			}
			next := m.removals[0]
			m.removals = m.removals[1:]
			m.mutex.Unlock()
			if !m.retry(next.name, next.key, func() error { return next.remove(next.key) }) {
				return
			}
		}
	}
}

// enqueue appends a frame to the queue; the lock is held.
func (m *Machine) enqueue(frame any, sent func()) {
	m.outbox = append(m.outbox, outgoing{frame: frame, generation: m.generation, sent: sent})
	select {
	case m.outboxWake <- struct{}{}:
	default:
	}
}

// deliverQueue writes the queue's frames in order until Close. A frame that finds no connection is
// dropped with the rest of its generation's queue: what must not be lost is queued again at the
// next Deliver.
func (m *Machine) deliverQueue() {
	for {
		select {
		case <-m.outboxWake:
		case <-m.closing:
			return
		}
		for {
			m.mutex.Lock()
			if len(m.outbox) == 0 {
				m.mutex.Unlock()
				break
			}
			next := m.outbox[0]
			m.outbox = m.outbox[1:]
			m.sending = true
			m.mutex.Unlock()
			err := m.options.Send(next.generation, next.frame)
			m.mutex.Lock()
			m.sending = false
			if err != nil {
				m.outbox = slices.DeleteFunc(m.outbox, func(queued outgoing) bool { return queued.generation == next.generation })
			} else if next.sent != nil && next.generation == m.generation {
				next.sent()
			}
			m.signalChanged()
			m.mutex.Unlock()
		}
	}
}

// occupied are the runs whose slots are taken; the lock is held.
func (m *Machine) occupied() []uuid.UUID {
	occupied := []uuid.UUID{}
	for _, key := range m.sortedPairs() {
		if m.pairs[key].occupies {
			occupied = append(occupied, key.Assignment)
		}
	}
	return occupied
}

// sortedPairs are the known pairs in a fixed order; the lock is held.
func (m *Machine) sortedPairs() []Pair {
	keys := slices.Collect(maps.Keys(m.pairs))
	sort.Slice(keys, func(left, right int) bool { return less(keys[left], keys[right]) })
	return keys
}

func less(left, right Pair) bool {
	if left.Assignment != right.Assignment {
		return left.Assignment.String() < right.Assignment.String()
	}
	return left.Fence < right.Fence
}

// signalChanged wakes a stop that waits; the lock is held.
func (m *Machine) signalChanged() {
	close(m.changed)
	m.changed = make(chan struct{})
}

func finished(held protocol.Held) protocol.Finished {
	outcome := protocol.Outcome{}
	if held.Outcome != nil {
		outcome = *held.Outcome
	}
	return protocol.Finished{
		Type: protocol.TypeFinished, Assignment: held.Assignment, Fence: held.Fence, Outcome: outcome, Digest: held.Digest, LogBytes: held.LogBytes,
		Stages: held.Stages, Load: held.Load, UnitResults: held.UnitResults, Unprepared: held.Unprepared,
	}
}

// report says on a wide event that a durable write or a removal of the agent failed.
func (m *Machine) report(name string, key Pair, err error) {
	we := wideevent.Begin(m.options.Emitter, name)
	we.UUID("assignment.id", key.Assignment).Int64("assignment.fence", key.Fence).Bool("degraded", true).Failure(err)
	we.Emit()
}
