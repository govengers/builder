package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// AgentRecords is what the hub writes and reads of the agents (repository.AgentRepository).
type AgentRecords interface {
	Connect(ctx context.Context, key uuid.UUID, connection model.AgentConnection) (generation int64, forgotten *time.Time, err error)
	Forget(ctx context.Context, key uuid.UUID) (*model.Agent, error)
	Reconciled(ctx context.Context, key, session uuid.UUID, forgottenAt time.Time) error
	Disconnect(ctx context.Context, key uuid.UUID, generation int64) error
	SetPulling(ctx context.Context, key uuid.UUID, generation int64, images []string) error
	Drain(ctx context.Context, key uuid.UUID, generation int64) error
	Stale(ctx context.Context, kept map[uuid.UUID]int64) (stale []model.AgentGeneration, more bool, err error)
	List(ctx context.Context) ([]model.Agent, error)
	Absent(ctx context.Context, connected []uuid.UUID) ([]uuid.UUID, error)
}

// AgentKeys reads the agents' keys (repository.KeyRepository).
type AgentKeys interface {
	ByID(ctx context.Context, id uuid.UUID) (*model.APIKey, error)
	// AllowsAssignment says whether the key's projects take the assignment's (B175); known is
	// false where the record has no such assignment.
	AllowsAssignment(ctx context.Context, id, assignment uuid.UUID) (allowed, known bool, err error)
}

// AgentLeadership is what the hub reads of the leadership (B81): whether the server leads now,
// its epoch, and the fence of a write. Nil for a server that always leads.
type AgentLeadership interface {
	Available() error
	Epoch() int64
	FenceContext(ctx context.Context) (context.Context, context.CancelFunc)
	Confirm(ctx context.Context) error
}

// AgentConnection is one agent socket as the hub drives it: Close ends it with a close code and
// a reason (B82), once; later calls do nothing.
type AgentConnection interface {
	Close(code int, reason string)
	Send(frame any) error
}

// AgentObserver follows the agents' current connections (the dispatch of runs to them, B83):
// Connected answers the runs to deliver again in welcome, Received takes every frame of a
// current connection in order, Disconnected ends a current connection. None may block long.
type AgentObserver interface {
	Connected(ctx context.Context, key uuid.UUID, generation int64, hello model.AgentConnection, connection AgentConnection) (AgentWelcome, error)
	Received(key uuid.UUID, generation int64, frameType string, frame []byte) error
	// ReceivedLog is a binary frame of a current connection: log bytes (B89).
	ReceivedLog(key uuid.UUID, generation int64, frame []byte) error
	Disconnected(key uuid.UUID, generation int64)
	// PoolChanged follows a change of what the pool says of the agents' images: a report the hub
	// took, or new targets (B91).
	PoolChanged()
	// Leading follows the server becoming the active leader (B81), at its start and after every
	// pause.
	Leading()
	// Revoked is an agent whose key was revoked or deleted, connected or not.
	Revoked(key uuid.UUID)
	// Owners are the agents that own running runs, connected or not: their keys are checked
	// with every connected one's (B82).
	Owners() []uuid.UUID
}

// AgentWelcome is what a connection's welcome carries beside its generation: the assignments
// delivered again, and the frames sent right after it, `settled` of the runs the agent holds that
// ended (B83, B86).
type AgentWelcome struct {
	Assignments []protocol.Assign
	// Resends ask for the bytes of the logs of held pairs that this server lacks; they go before
	// the settled frames.
	Resends []protocol.Resend
	Settled []protocol.Settled
	// Sent, if set, is called once the welcome and its settled frames went out: frames for the
	// connection wait until then.
	Sent func()
	// Scope is what the admitted connection takes (B175): its pool targets are told by it.
	Scope model.AgentScope
}

// closeInternalError is the close of a connection the server cannot serve (1011): the agent dials
// again.
const closeInternalError = 1011

// The reasons a connection ended, the closed label set of builder_agent_disconnects_total.
const (
	DisconnectReplaced  = "replaced"  // a newer hello of the agent took over (4000)
	DisconnectRevoked   = "revoked"   // the agent's key was revoked (4401)
	DisconnectIdle      = "idle"      // no frame for IdleTimeout
	DisconnectMalformed = "malformed" // a malformed frame (1007)
	DisconnectClosed    = "closed"    // the agent closed it, or the network did
	DisconnectShutdown  = "shutdown"  // the server stops
	DisconnectUnchecked = "unchecked" // the agent's key could not be checked (1013)
	DisconnectRebound   = "rebound"   // the key's projects changed (1013, B175)
)

var disconnectReasons = []string{DisconnectReplaced, DisconnectRevoked, DisconnectIdle, DisconnectMalformed, DisconnectClosed, DisconnectShutdown, DisconnectUnchecked, DisconnectRebound}

// The outcomes of a dial, the closed label set of builder_agent_connections_total.
const (
	ConnectionAccepted     = "accepted"
	ConnectionUnauthorized = "unauthorized"    // 4401
	ConnectionNoHello      = "no_hello"        // 4408
	ConnectionVersion      = "version"         // 4409
	ConnectionExecutes     = "server_executes" // 4410
	ConnectionNotLeader    = "not_leader"      // 4503
	ConnectionMalformed    = "malformed"       // 1007
	ConnectionFailed       = "failed"          // the record refused the connect
)

var connectionOutcomes = []string{
	ConnectionAccepted, ConnectionUnauthorized, ConnectionNoHello, ConnectionVersion, ConnectionExecutes, ConnectionNotLeader, ConnectionMalformed,
	ConnectionFailed,
}

// agentWriteTimeout bounds one write of an agent's row.
const agentWriteTimeout = 10 * time.Second

// AgentHub keeps the agents' current connections (B82): one per agent key, the one of the
// highest generation; a newer hello replaces an older connection with 4000, a revoked key closes
// its agent's with 4401. It records each connect and disconnect (one write each, audited).
type AgentHub struct {
	records  AgentRecords
	keys     AgentKeys
	leader   AgentLeadership
	feed     livewire.ChangeFeed
	emitter  wideevent.Emitter
	grace    time.Duration
	standbys bool
	// afterFunc arms dismissal, a pause's closing of the agents (B85).
	afterFunc  func(delay time.Duration, work func()) func() bool
	dismissal  dismissal
	dismissed  func() func() // OnDismissal
	connected  prometheus.GaugeFunc
	dials      *prometheus.CounterVec
	disconnect *prometheus.CounterVec

	// observer follows the connections; nil until SetObserver.
	observer AgentObserver
	// pool is the agents' pool: its targets and the agents' reports (B91, agentpool.go).
	pool *agentPool
	// policy answers an agent's runs' execution policy from its hello (B74).
	policy func(agent model.AgentConnection) string

	mutex   sync.Mutex
	current map[uuid.UUID]*agentLink
	// absentSince is since when each expected agent without a connection has been without one.
	absentSince map[uuid.UUID]time.Time
	// drains wakes the writes of the draining agents' capacity; undrained holds the generation of
	// each agent's write still to do, which outlives the connection: a drained agent is gone at once.
	drains    chan struct{}
	undrained map[uuid.UUID]int64
	// roomed announces a change of some connection's noRoom, which no record holds (Feed).
	roomed chan struct{}
	closed bool
	// seen is the highest generation the hub admitted per agent, kept across disconnects: a
	// connect of a lower one, delayed past a newer one's whole connection, is not admitted.
	seen map[uuid.UUID]int64
	// runtimes is, per agent and session, the runtime its hello named (B150), kept across
	// disconnects: the session the record holds, the one it held before (a list read may still
	// show it), and those whose write did not answer.
	runtimes map[uuid.UUID]map[uuid.UUID]helloNamed
	// held is, per agent, the session of its last written hello.
	held map[uuid.UUID]uuid.UUID
	// keyLocks serialise per agent its admission, its revocation and the reconciliation's mark
	// of its row (lockKey).
	keyLocks map[uuid.UUID]*keyLock
	// checking are the keys waiting for their check, kept however many come (Check); checked
	// wakes the worker that checks them.
	checking map[uuid.UUID]bool
	checked  chan struct{}
	// pulled wakes the writer of what the agents pull.
	pulled chan struct{}
	// retrying are the keys whose check failed, checked again after a backoff (one armed retry,
	// checkTries the failed passes in a row).
	retrying   map[uuid.UUID]bool
	checkArmed bool
	checkTries int
}

// agentLink is an agent's current connection.
type agentLink struct {
	connection AgentConnection
	generation int64
	session    uuid.UUID
	// welcomed says the welcome went out: only then may the pool's frames follow it (B82, B91).
	welcomed bool
	// policy is the execution policy of the agent's runs, from its hello's limits (B74, B83).
	policy string
	// draining says that the connection's agent reported its drain (B153).
	draining bool
	// noRoom is what the connection's agent last said of its room: unlike a drain it goes back.
	noRoom bool
	// unprepared is what the connection's agent last said of why it holds its slots back.
	unprepared string
	// scope is what the connection takes (B158, B175).
	scope model.AgentScope
	// allowed are the frames' gate's answers for this connection, by assignment (B175).
	allowed map[uuid.UUID]bool
	// unknown counts the assignments of allowed the record does not have.
	unknown int
	// rebound says the connection is closed for its key's projects changing: its end counts so.
	rebound bool
}

// AgentHubOptions configure an AgentHub. AgentRecords, AgentKeys, ChangeFeed (the record's
// changes: the keys' revocations reach the hub through it), Emitter and Registerer are required;
// Leadership is nil for a server that always leads; Grace is B85's grace, which welcome tells.
type AgentHubOptions struct {
	AgentRecords AgentRecords
	AgentKeys    AgentKeys
	Leadership   AgentLeadership
	ChangeFeed   livewire.ChangeFeed
	Emitter      wideevent.Emitter
	Grace        time.Duration
	// Standbys says that other servers wait to take over: welcome then tells the agents their
	// fence, and the graces from an acquisition are longer (B85).
	Standbys bool
	// AfterFunc arms a pause's dismissal of the agents (B85), nil is time.AfterFunc.
	AfterFunc func(delay time.Duration, work func()) func() bool
	// PoolProjects reads the pool's targets, every project's image (B91).
	PoolProjects PoolProjects
	// ExecutionPolicy answers the execution policy of an agent's runs from its hello (B74, B83:
	// AgentExecutionPolicy).
	ExecutionPolicy func(agent model.AgentConnection) string
	Registerer      prometheus.Registerer
	Namespace       string
	// Absence are the absent agents' series registered before the hub exists, a standby's (B152);
	// nil: the hub registers its own.
	Absence *AgentAbsence
}

// NewAgentHub checks the options and registers the hub's metrics.
func NewAgentHub(options *AgentHubOptions) (*AgentHub, error) {
	if options == nil || options.AgentRecords == nil || options.AgentKeys == nil || options.ChangeFeed == nil || options.Emitter == nil ||
		options.Registerer == nil || options.Grace <= 0 || options.PoolProjects == nil || options.ExecutionPolicy == nil {
		return nil, errors.New("agent hub: AgentRecords, AgentKeys, ChangeFeed, Emitter, Registerer, PoolProjects, ExecutionPolicy and a Grace are required")
	}
	hub := &AgentHub{
		records: options.AgentRecords, keys: options.AgentKeys, leader: options.Leadership, feed: options.ChangeFeed, emitter: options.Emitter,
		grace: options.Grace, standbys: options.Standbys, afterFunc: options.AfterFunc, current: map[uuid.UUID]*agentLink{}, absentSince: map[uuid.UUID]time.Time{}, seen: map[uuid.UUID]int64{}, pool: newAgentPool(options.PoolProjects, options.Grace),
		runtimes: map[uuid.UUID]map[uuid.UUID]helloNamed{}, held: map[uuid.UUID]uuid.UUID{},
		keyLocks: map[uuid.UUID]*keyLock{}, checking: map[uuid.UUID]bool{}, checked: make(chan struct{}, 1), pulled: make(chan struct{}, 1), drains: make(chan struct{}, 1), undrained: map[uuid.UUID]int64{}, roomed: make(chan struct{}, 1),
		retrying: map[uuid.UUID]bool{}, policy: options.ExecutionPolicy,
	}
	if hub.afterFunc == nil {
		hub.afterFunc = hostAfterFunc
	}
	hub.connected = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: options.Namespace, Name: "agents_connected", Help: "Agents with a current connection.",
	}, func() float64 {
		hub.mutex.Lock()
		defer hub.mutex.Unlock()
		return float64(len(hub.current))
	})
	without := hub.countedAgents(options.Namespace, "agents_no_room", "Connected agents that offer no slot for lack of free space.",
		func(link *agentLink) bool { return link.noRoom })
	held := hub.countedAgents(options.Namespace, "agents_unprepared", "Connected agents that hold their slots back after sandboxes they could not prepare.",
		func(link *agentLink) bool { return link.unprepared != "" })
	hub.dials = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: options.Namespace, Name: "agent_connections_total", Help: "Agent dials by outcome.",
	}, []string{"outcome"})
	hub.disconnect = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: options.Namespace, Name: "agent_disconnects_total", Help: "Ends of agents' current connections by reason.",
	}, []string{"reason"})
	for _, outcome := range connectionOutcomes {
		hub.dials.WithLabelValues(outcome)
	}
	for _, reason := range disconnectReasons {
		hub.disconnect.WithLabelValues(reason)
	}
	for _, collector := range []prometheus.Collector{hub.connected, without, held, hub.dials, hub.disconnect} {
		if err := options.Registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("agent hub: register metrics: %w", err)
		}
	}
	absence := options.Absence
	if absence == nil {
		var err error
		if absence, err = NewAgentAbsence(options.Registerer, options.Namespace); err != nil {
			return nil, fmt.Errorf("agent hub: %w", err)
		}
	}
	absence.hub.Store(hub)
	return hub, nil
}

// countedAgents is the gauge of the connected agents that counted says of.
func (h *AgentHub) countedAgents(namespace, name, help string, counted func(*agentLink) bool) prometheus.GaugeFunc {
	return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Name: name, Help: help}, func() float64 {
		h.mutex.Lock()
		defer h.mutex.Unlock()
		count := 0
		for _, link := range h.current {
			if counted(link) {
				count++
			}
		}
		return float64(count)
	})
}

// Dials are the dials by outcome (builder_agent_connections_total), for the tests.
func (h *AgentHub) Dials() *prometheus.CounterVec { return h.dials }

// Disconnects are the ends of current connections by reason (builder_agent_disconnects_total).
func (h *AgentHub) Disconnects() *prometheus.CounterVec { return h.disconnect }

// SetObserver names who follows the connections (the dispatch of runs); set it before the hub
// admits its first agent.
func (h *AgentHub) SetObserver(observer AgentObserver) { h.observer = observer }

// Receive hands a frame of an agent's connection to the observer, in order, if it is the agent's
// current connection; a frame of an older connection is dropped (B82).
func (h *AgentHub) Receive(key uuid.UUID, generation int64, frameType string, frame []byte) error {
	if !h.Current(key, generation) {
		return nil
	}
	if frameType == protocol.TypePool { // the hub's own: the pool's reports (B91)
		return h.receivePool(key, generation, frame)
	}
	if !h.allowsFrame(key, generation, framesAssignment(frame)) {
		return nil
	}
	if h.observer != nil { // first: a draining agent's slots go before anything is written
		if err := h.observer.Received(key, generation, frameType, frame); err != nil {
			return err
		}
	}
	if frameType == protocol.TypeCapacity {
		h.noteCapacity(key, generation, frame)
	}
	return nil
}

// noteCapacity has the record learn of an agent's drain (the fleet shows it, B153), off the
// socket's reader, and keeps what it says of its room; the observer reads and judges the frame
// itself.
func (h *AgentHub) noteCapacity(key uuid.UUID, generation int64, frame []byte) {
	var report protocol.CapacityReport
	if protocol.Decode(frame, &report) != nil {
		return
	}
	h.mutex.Lock()
	defer h.mutex.Unlock()
	link, found := h.current[key]
	if !found || link.generation != generation {
		return
	}
	if report.Draining && !link.draining {
		link.draining, h.undrained[key] = true, generation
		signal(h.drains)
	}
	if report.NoRoom != link.noRoom || model.SummaryLine(report.Unprepared) != link.unprepared {
		link.noRoom, link.unprepared = report.NoRoom, model.SummaryLine(report.Unprepared)
		signal(h.roomed)
	}
}

// writeDrains records the draining connections as they come, until ctx ends.
func (h *AgentHub) writeDrains(ctx context.Context) {
	defer func() { _ = recover() }() // CON-001: a panic here only ends the drains' writes
	retry := newAgentRetry(func() { signal(h.drains) })
	defer retry.stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.drains:
			retry.after(h.recordDrains(ctx))
		}
	}
}

// recordDrains writes the capacity of every draining connection the record does not have yet; one
// that failed, a pause's among them, is tried again. A newer connection's record stays its own.
func (h *AgentHub) recordDrains(ctx context.Context) reconcileOutcome {
	h.mutex.Lock()
	pending := maps.Clone(h.undrained)
	h.mutex.Unlock()
	outcome := reconciled
	for key, generation := range pending {
		we := wideevent.Begin(h.emitter, "agent.drain")
		we.UUID("agent.key", key).Int64("agent.generation", generation)
		writing, release := h.fence(ctx)
		bounded, cancel := context.WithTimeout(writing, agentWriteTimeout)
		err := h.records.Drain(bounded, key, generation)
		cancel()
		release()
		if err != nil && !errors.Is(err, model.ErrNotFound) {
			we.Bool("degraded", true).Failure(err)
			outcome = reconcileFailed
		} else {
			h.mutex.Lock()
			if h.undrained[key] == generation {
				delete(h.undrained, key)
			}
			h.mutex.Unlock()
			we.Success()
		}
		we.Emit()
	}
	return outcome
}

// ReceiveLog hands a binary frame of an agent's connection to the observer, if it is the agent's
// current connection (B89).
func (h *AgentHub) ReceiveLog(key uuid.UUID, generation int64, frame []byte) error {
	if h.observer == nil || !h.Current(key, generation) || !h.allowsFrame(key, generation, logsAssignment(frame)) {
		return nil
	}
	return h.observer.ReceivedLog(key, generation, frame)
}

// Grace is B85's grace, as welcome tells it.
func (h *AgentHub) Grace() time.Duration { return h.grace }

// The bounds beside the grace of a server with standbys (B85): an agent fences itself fenceMargin
// before the grace, and a new leader waits formerLeaderReach longer, since a former leader may
// have spoken to an agent until then.
const (
	fenceMargin       = protocol.FenceMarginSeconds * time.Second
	formerLeaderReach = 45 * time.Second
)

// Standbys says whether other servers wait to take over; false without a hub (a test's dispatch).
func (h *AgentHub) Standbys() bool { return h != nil && h.standbys }

// Fence is the agents' self-fence's bound as welcome tells it, 0 without standbys: the agents keep
// their own.
func (h *AgentHub) Fence() time.Duration {
	if !h.standbys {
		return 0
	}
	return h.grace - fenceMargin
}

// pausedSocketBound is how long a paused leader with standbys keeps its agents' sockets (B85):
// another may lead by now, and they must reach it.
const pausedSocketBound = 20 * time.Second

// Paused tells the hub that the leadership was withdrawn (leadership.Hooks.Withdrawn). With
// standbys every agent's connection is closed with 4503 once pausedSocketBound passed without a
// Restored: the agents dial for the leader anew. It does not block, and takes no lock the
// dispatch or a file call may hold.
func (h *AgentHub) Paused() {
	if !h.standbys {
		return
	}
	h.dismissal.arm(func(pause uint64) func() bool {
		return h.afterFunc(pausedSocketBound, func() { h.dismiss(pause) })
	})
}

// Restored tells the hub that the server leads (leadership.Hooks.Restored): it ends a pause's
// dismissal of the agents.
func (h *AgentHub) Restored() { h.dismissal.disarm() }

// dismiss closes the agents for the pause of that number, unless it ended meanwhile: the number
// is checked and the connections are taken under one lock, so a later connection is not closed.
func (h *AgentHub) dismiss(pause uint64) {
	defer func() { _ = recover() }() // CON-001: a panic here only leaves connections open
	h.mutex.Lock()
	var links []*agentLink
	var letGo func()
	// the pause's check and both snapshots are one step: a resume comes before or after it, whole
	h.dismissal.take(pause, func() {
		links = slices.Collect(maps.Values(h.current))
		if h.dismissed != nil {
			letGo = h.dismissed()
		}
	})
	h.mutex.Unlock()
	told := make(chan struct{})
	go func() {
		defer close(told)
		closeLinks(links, protocol.CloseNotLeader, "not the leader")
	}()
	if letGo == nil {
		<-told
		return
	}
	select {
	case <-told:
	case <-time.After(agentFarewell): // a close that blocks holds back nobody else's
	}
	letGo()
	<-told
}

// rejoin closes every agent's current connection with 4503 once a pause was resumed and confirmed
// (B162): the agents dial again at once. It takes the connections open now and does not wait for
// their closes.
func (h *AgentHub) rejoin() {
	h.mutex.Lock()
	links := slices.Collect(maps.Values(h.current))
	h.mutex.Unlock()
	leadAnew(links)
}

// rejoinOne is rejoin for the agent of key, if it has a connection now.
func (h *AgentHub) rejoinOne(key uuid.UUID) {
	h.mutex.Lock()
	link, found := h.current[key]
	h.mutex.Unlock()
	if found {
		leadAnew([]*agentLink{link})
	}
}

func leadAnew(links []*agentLink) {
	go func() {
		defer func() { _ = recover() }() // CON-001: a panic here only leaves connections open
		closeLinks(links, protocol.CloseNotLeader, "leading anew")
	}()
}

// agentFarewell is how long the agents' close frames go ahead of the reset of every connection.
const agentFarewell = 100 * time.Millisecond

// OnDismissal sets what else a paused leader lets go of at the same deadline (B162): take is
// called at the deadline, while the pause is checked, and must only take what is open then; what it
// answers closes that, after the agents were told. Call it before the leadership runs.
func (h *AgentHub) OnDismissal(take func() (release func())) { h.dismissed = take }

// dismissal is the armed closing of a paused leader's agents, under a lock of its own.
type dismissal struct {
	mutex sync.Mutex
	stop  func() bool // nil while none is armed
	pause uint64      // the armed one's number
}

func (d *dismissal) arm(timer func(pause uint64) (stop func() bool)) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.stop == nil {
		d.pause++
		d.stop = timer(d.pause)
	}
}

func (d *dismissal) disarm() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.stop != nil {
		d.stop()
		d.stop = nil
	}
}

// take ends the armed dismissal of that number and runs then while no resume can end it: one that
// fired as it was disarmed closes nothing, also where a later pause armed another.
func (d *dismissal) take(pause uint64, then func()) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.stop == nil || d.pause != pause {
		return
	}
	d.stop = nil
	then()
}

// Leading tells the observer that the server has become the active leader
// (leadership.Hooks.Led): not the change feed's resync, which waits for its connection.
func (h *AgentHub) Leading() {
	if h.observer != nil {
		h.observer.Leading()
	}
}

// Admit answers ErrNotLeading while the server does not lead: a dial is closed with 4503.
func (h *AgentHub) Admit() error {
	if h.leader == nil {
		return nil
	}
	return h.leader.Available()
}

// admitted says whether the leadership's admission stands: not from the loss on, which is ahead of
// the pause's hooks. Unlike Admit it holds through a resume's end.
func (h *AgentHub) admitted() bool {
	ctx, release := h.fence(context.Background())
	defer release()
	return ctx.Err() == nil
}

// confirm commits, now, that this process still leads (B162); it waits for the other instance.
func (h *AgentHub) confirm(ctx context.Context) error {
	if h.leader == nil {
		return nil
	}
	return h.leader.Confirm(ctx)
}

// Epoch is the leader's epoch, which welcome tells.
func (h *AgentHub) Epoch() int64 {
	if h.leader == nil {
		return 0
	}
	return h.leader.Epoch()
}

// Counted counts a dial's outcome.
func (h *AgentHub) Counted(outcome string) {
	h.dials.WithLabelValues(outcome).Inc()
}

// Connect records an agent's hello and makes connection the agent's current one: the record
// raises the agent's generation, which Connect answers. The connection it replaces is closed with
// 4000 and arms nothing; a connection whose generation an even newer hello passed meanwhile, or
// that is not above the highest generation the hub ever admitted for the agent, is closed itself
// (4000). A key that is no active agent key any more is model.ErrNotFound, a pause that ended the
// write the leadership's error. The agent's admission and its revocation are serialised per key,
// and the key is checked once more before the connection is answered: a revocation never leaves
// a connection of its key behind.
func (h *AgentHub) Connect(ctx context.Context, key uuid.UUID, hello model.AgentConnection, connection AgentConnection) (int64, AgentWelcome, error) {
	// The agent's lock may be held by a give-up's attempt (agentdeadline.go): a hello waits for it
	// within the agent's dial window, else the dial closes with 1013 and the agent dials again.
	locking, cancelLocking := context.WithTimeout(ctx, agentWelcomeWait)
	unlockKey, err := h.lockKey(locking, key)
	cancelLocking()
	if err != nil {
		h.Counted(ConnectionFailed)
		if ctx.Err() == nil {
			connection.Close(protocol.CloseTryAgain, "the agent's runs are being decided; dial again")
		}
		return 0, AgentWelcome{}, err
	}
	defer unlockKey()
	generation, err := h.admission(ctx, key, &hello, connection)
	if err != nil {
		return 0, AgentWelcome{}, err
	}
	h.mutex.Lock()
	if h.closed {
		h.mutex.Unlock()
		h.Counted(ConnectionFailed) // its row stays connected until the next start's reconciliation
		connection.Close(closeGoingAway, "the server stops")
		return 0, AgentWelcome{}, errors.New("agent hub: the server stops")
	}
	replaced := h.current[key]
	if generation <= h.seen[key] {
		h.mutex.Unlock()
		h.Counted(ConnectionAccepted)
		h.disconnect.WithLabelValues(DisconnectReplaced).Inc()
		connection.Close(protocol.CloseReplaced, "replaced")
		return generation, AgentWelcome{}, nil
	}
	h.admitLocked(key, &agentLink{connection: connection, generation: generation, session: hello.Session, policy: h.policyOf(hello), scope: hello.Scope, noRoom: hello.NoRoom, unprepared: model.SummaryLine(hello.Unprepared)})
	h.mutex.Unlock()
	h.Counted(ConnectionAccepted)
	if replaced != nil {
		h.closeReplaced(replaced)
	}
	// A revocation that committed after the write found no connection of the key yet: the key
	// is read once more, under the key's lock. A connection it closed is no connection at all.
	if err := h.checkKeyLocked(ctx, key); err != nil {
		h.Disconnect(ctx, key, generation, err.reason)
		return 0, AgentWelcome{}, err
	}
	welcome, err := h.welcome(ctx, key, generation, hello, connection)
	if err != nil {
		return 0, AgentWelcome{}, err
	}
	welcome.Scope = hello.Scope
	return generation, welcome, nil
}

// admission completes the hello with what the server says of it, its scope from the key as read
// under the key's lock (B175) and a forget of its session (B85), and writes it: the connection's
// generation. The caller holds the key's lock.
func (h *AgentHub) admission(ctx context.Context, key uuid.UUID, hello *model.AgentConnection, connection AgentConnection) (int64, error) {
	bound, err := h.boundProjects(ctx, key, connection)
	if err != nil {
		return 0, err
	}
	hello.Scope = model.NewAgentScope(bound, hello.Projects)
	generation, forgotten, err := h.connect(ctx, key, *hello)
	hello.Forgotten = forgotten
	return generation, err
}

// boundProjects reads the projects the key is bound to (B175), under the key's lock. A key the
// record does not have is bound to none: the record refuses its hello. A key it cannot read
// refuses the dial as a failed check does.
func (h *AgentHub) boundProjects(ctx context.Context, id uuid.UUID, connection AgentConnection) (model.KeyProjects, error) {
	reading, cancel := context.WithTimeout(ctx, agentWriteTimeout)
	defer cancel()
	key, err := h.keys.ByID(reading, id)
	switch {
	case errors.Is(err, model.ErrNotFound):
		return model.KeyProjects{}, nil
	case err == nil:
		return key.Projects, nil
	}
	h.Counted(ConnectionFailed)
	if admitError := h.Admit(); admitError != nil {
		connection.Close(protocol.CloseNotLeader, "not the leader")
		return nil, errors.Join(admitError, err)
	}
	connection.Close(protocol.CloseTryAgain, keyUncheckedReason)
	return nil, fmt.Errorf("read the agent's key: %w", err)
}

// admitLocked makes link the agent's current connection; the caller holds the hub's mutex.
func (h *AgentHub) admitLocked(key uuid.UUID, link *agentLink) {
	if link.noRoom || link.unprepared != "" {
		signal(h.roomed) // the record has the connection already and may have been read without this
	}
	h.seen[key] = link.generation
	h.current[key] = link
	delete(h.absentSince, key)
	h.pool.forget(key) // a report is its connection's: the new one sends its own
}

// helloNamed is what a hello names that the record does not hold: the runtime (B150) and the
// projects (B158), beside the projects its key was bound to then (B175).
type helloNamed struct {
	runtime  string
	projects model.AgentProjects
	bound    model.KeyProjects
}

// noteRuntime keeps what a hello names (helloNamed) under its session, so it is read only
// beside a record of that session.
func (h *AgentHub) noteRuntime(key uuid.UUID, hello model.AgentConnection) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	if h.runtimes[key] == nil {
		h.runtimes[key] = map[uuid.UUID]helloNamed{}
	}
	h.runtimes[key][hello.Session] = helloNamed{runtime: model.AgentRuntime(hello.Runtime), projects: hello.Projects, bound: hello.Scope.KeyProjects()}
}

// keepRuntime records that the record holds this session: its runtime stays, and that of the
// session held before, for a list read that began before the write; the others go.
func (h *AgentHub) keepRuntime(key, session uuid.UUID) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	named := h.runtimes[key]
	kept := map[uuid.UUID]helloNamed{session: named[session]}
	if before, found := named[h.held[key]]; found {
		kept[h.held[key]] = before
	}
	h.runtimes[key], h.held[key] = kept, session
}

// nameUnrecorded gives each agent what the record does not hold: the runtime and projects of the
// session its record holds, and whether the connection it holds has no room (B172).
func (h *AgentHub) nameUnrecorded(agents []model.Agent) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	for index := range agents {
		agent := &agents[index]
		named := h.runtimes[agent.KeyID][agent.Session]
		agent.Runtime, agent.Projects, agent.KeyProjects = named.runtime, named.projects, named.bound
		link, connected := h.current[agent.KeyID]
		agent.NoRoom = connected && link.generation == agent.Generation && link.noRoom
		if connected && link.generation == agent.Generation {
			agent.Unprepared = link.unprepared
		}
	}
}

// AgentRoomsTable is the name under which the agents' room changes in the engine's change feed: no
// table of the record (Feed).
const AgentRoomsTable = "agent_rooms"

// Feed is the engine's change feed: the changes of inner, and one of AgentRoomsTable whenever an
// agent has no room or has it again, which only the hub knows.
func (h *AgentHub) Feed(inner livewire.ChangeFeed) livewire.ChangeFeed {
	return announcedFeed{inner: inner, table: AgentRoomsTable, announced: h.roomed}
}

// closeReplaced ends the connection a newer one of the agent took over from.
func (h *AgentHub) closeReplaced(replaced *agentLink) {
	h.disconnect.WithLabelValues(DisconnectReplaced).Inc()
	replaced.connection.Close(protocol.CloseReplaced, "replaced")
}

// welcome asks the observer what the connection's welcome carries; one it cannot answer closes
// the connection, which is then no connection, so nothing keeps it current.
func (h *AgentHub) welcome(ctx context.Context, key uuid.UUID, generation int64, hello model.AgentConnection, connection AgentConnection) (AgentWelcome, error) {
	if h.observer == nil {
		return AgentWelcome{Assignments: []protocol.Assign{}}, nil
	}
	welcome, err := h.observer.Connected(ctx, key, generation, hello, &knowing{AgentConnection: connection, hub: h, key: key, generation: generation})
	if err == nil {
		h.learnWelcome(key, generation, hello, welcome)
	}
	if err != nil {
		if errors.Is(err, errAssignmentsInFlight) || errors.Is(err, errNotConfirmed) {
			connection.Close(protocol.CloseTryAgain, "the server cannot answer the hello yet; dial again")
		} else {
			connection.Close(closeInternalError, "the record could not be read")
		}
		h.Disconnect(ctx, key, generation, DisconnectClosed)
	}
	return welcome, err
}

// keyLock is one agent's lock, with the holders and waiters that keep it in keyLocks.
type keyLock struct {
	held  chan struct{}
	users int
}

// lockKey takes the agent's lock and answers its release, or ctx's error when ctx ends first.
func (h *AgentHub) lockKey(ctx context.Context, key uuid.UUID) (func(), error) {
	h.mutex.Lock()
	lock, found := h.keyLocks[key]
	if !found {
		lock = &keyLock{held: make(chan struct{}, 1)}
		h.keyLocks[key] = lock
	}
	lock.users++
	h.mutex.Unlock()
	leave := func() {
		h.mutex.Lock()
		defer h.mutex.Unlock()
		if lock.users--; lock.users == 0 {
			delete(h.keyLocks, key)
		}
	}
	select {
	case lock.held <- struct{}{}:
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
	return func() {
		<-lock.held
		leave()
	}, nil
}

// connect writes the agent's hello, fenced and bounded.
func (h *AgentHub) connect(ctx context.Context, key uuid.UUID, hello model.AgentConnection) (int64, *time.Time, error) {
	h.noteRuntime(key, hello) // before the write, whose change has the list read again at once
	writing, release := h.fence(ctx)
	defer release()
	bounded, cancel := context.WithTimeout(writing, agentWriteTimeout)
	defer cancel()
	generation, forgotten, err := h.records.Connect(bounded, key, hello)
	switch {
	case err == nil:
		h.keepRuntime(key, hello.Session)
		return generation, forgotten, nil
	case errors.Is(err, model.ErrNotFound):
		h.Counted(ConnectionUnauthorized)
		return 0, nil, err
	}
	// A pause ended the write: the fence's cause tells it even when the server leads again by now.
	if cause := context.Cause(writing); cause != nil && ctx.Err() == nil {
		h.Counted(ConnectionNotLeader)
		return 0, nil, errors.Join(cause, err)
	}
	if admitError := h.Admit(); admitError != nil {
		h.Counted(ConnectionNotLeader)
		return 0, nil, errors.Join(admitError, err)
	}
	h.Counted(ConnectionFailed)
	return 0, nil, err
}

// closeGoingAway is the close of every agent connection at the server's stop.
const closeGoingAway = 1001

// Current says whether generation is the agent's current connection: only its frames count.
func (h *AgentHub) Current(key uuid.UUID, generation int64) bool {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	link, found := h.current[key]
	return found && link.generation == generation
}

// Disconnect ends the agent's connection of generation, if it is the current one, and records
// it; the end of a replaced connection changes nothing.
func (h *AgentHub) Disconnect(ctx context.Context, key uuid.UUID, generation int64, reason string) {
	h.mutex.Lock()
	link, found := h.current[key]
	current := found && link.generation == generation
	if current {
		delete(h.current, key)
		h.absentSince[key] = time.Now()
		h.pool.forget(key) // its runtime may change before it says hello again
	}
	rebound := current && link.rebound
	h.mutex.Unlock()
	if !current {
		return
	}
	if rebound && reason == DisconnectUnchecked { // both are a 1013, which is all the socket knows
		reason = DisconnectRebound
	}
	h.disconnect.WithLabelValues(reason).Inc()
	if h.observer != nil {
		h.observer.Disconnected(key, generation)
	}
	writing, release := h.fence(context.WithoutCancel(ctx))
	defer release()
	bounded, cancel := context.WithTimeout(writing, agentWriteTimeout)
	defer cancel()
	if err := h.records.Disconnect(bounded, key, generation); err != nil {
		wideevent.FromContext(ctx).Err("agent.disconnect_error", err).Bool("degraded", true)
	}
}

// Run follows the record's changes until ctx ends: a revoked key closes its agent's connection
// with 4401 at once (B82), and every resynchronisation checks every connected agent's key.
func (h *AgentHub) Run(ctx context.Context) error {
	checkAll := make(chan struct{}, 1)
	reconcile := make(chan struct{}, 1)
	refreshPool := make(chan struct{}, 1)
	checking, stopChecking := context.WithCancel(ctx)
	var workers sync.WaitGroup
	// The pool's targets have a worker of their own: a read of the projects never holds a key's check.
	workers.Go(func() { h.refreshPoolUntil(checking, refreshPool) })
	// The key checks have a worker of their own: a revocation never waits behind a
	// reconciliation's batch (B82); the two meet only on one agent's lock.
	workers.Go(func() {
		defer func() { _ = recover() }() // CON-001: a panic here only ends the checks
		for {
			select {
			case <-checking.Done():
				return
			case <-h.checked:
				h.checkKeys(checking, h.waitingKeys())
			case <-checkAll:
				h.checkKeys(checking, h.knownKeys())
			}
		}
	})
	workers.Go(func() {
		defer func() { _ = recover() }() // CON-001: a panic here only ends the reconciliation
		retry := newAgentRetry(func() { signal(reconcile) })
		defer retry.stop()
		for {
			select {
			case <-checking.Done():
				return
			case <-reconcile:
				retry.after(h.reconcile(checking))
			}
		}
	})
	workers.Go(func() { h.recordPullingUntil(checking) })
	workers.Go(func() { h.writeDrains(checking) })
	err := h.feed.Run(ctx, func(change livewire.Change) {
		if change.Table == "projects" { // a project's image may have changed: the pool's targets (B91)
			signal(refreshPool)
			return
		}
		if change.Table != "api_keys" {
			return
		}
		key, parseError := uuid.Parse(change.ID)
		if parseError != nil {
			return
		}
		// A key without a connection is checked too: a revoked agent's runs end at once (B82).
		h.Check(key)
	}, func() {
		// The feed (re)connected: at the start and after every resume (it listens while the
		// server leads, B81). Rows a lost disconnect left are marked, every key is checked.
		signal(reconcile)
		signal(checkAll)
		signal(refreshPool)
		signal(h.drains)
	})
	stopChecking()
	workers.Wait()
	if ctx.Err() != nil {
		return nil //nolint:nilerr // the server stops: the feed's end is its cancel
	}
	return err
}

// signal wakes whoever waits on wake, without waiting itself.
func signal(wake chan<- struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

// reconcileOutcome is how a pass of the reconciliation ended.
type reconcileOutcome int

const (
	reconciled      reconcileOutcome = iota // every stale row is marked
	reconcileMore                           // the pass marked its limit: the next goes at once
	reconcileFailed                         // the next goes after a backoff
)

// agentRetry runs the reconciliation's next pass until one marks every stale row: at once after
// a full pass, after a backoff from 1 s doubling up to 30 s after a failed one.
type agentRetry struct {
	wake     func()
	failures int
	timer    *time.Timer
}

// The backoff of a failed reconciliation, doubling from the first to the last.
const (
	agentRetryFirst = time.Second
	agentRetryLast  = 30 * time.Second
)

func newAgentRetry(wake func()) *agentRetry { return &agentRetry{wake: wake} }

// after schedules the pass that follows one that ended with outcome.
func (r *agentRetry) after(outcome reconcileOutcome) {
	switch outcome {
	case reconciled:
		r.failures = 0
	case reconcileMore:
		r.failures = 0
		r.wake()
	case reconcileFailed:
		delay := min(agentRetryFirst<<min(r.failures, 5), agentRetryLast)
		r.failures++
		r.stop()
		r.timer = time.AfterFunc(delay, r.wake)
	}
}

func (r *agentRetry) stop() {
	if r.timer != nil {
		r.timer.Stop()
	}
}

// reconcile marks every agent disconnected that the record shows connected but no connection of
// this hub holds or is being made (B82): a disconnect a pause or the stop lost, a Connect the stop
// refused after its write, the rows of a process that died. A unit of work of its own, fenced; a
// pass marks a bounded number, and says whether another must follow.
func (h *AgentHub) reconcile(ctx context.Context) reconcileOutcome {
	we := wideevent.Begin(h.emitter, "agent.reconcile")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	h.mutex.Lock()
	kept := make(map[uuid.UUID]int64, len(h.current))
	for key, link := range h.current {
		kept[key] = link.generation
	}
	h.mutex.Unlock()
	reading, cancel := context.WithTimeout(ctx, agentWriteTimeout)
	stale, more, err := h.records.Stale(reading, kept)
	cancel()
	marked := 0
	var failures []error
	if err != nil {
		failures = append(failures, err)
	}
	for _, row := range stale {
		done, markError := h.disconnectStale(ctx, row)
		if markError != nil {
			failures = append(failures, markError)
		}
		if done {
			marked++
		}
	}
	we.Int("agents.connected", len(kept)).Int("agents.marked_disconnected", marked).Bool("agents.more", more)
	if err := errors.Join(failures...); err != nil {
		we.Failure(err)
		return reconcileFailed
	}
	we.Success()
	if more {
		return reconcileMore
	}
	return reconciled
}

// disconnectStale marks the agent's row disconnected unless a connection of its generation is
// current by now; under the agent's lock no connect of it is in flight meanwhile, so a row a
// connect wrote after the list is either registered or left behind.
func (h *AgentHub) disconnectStale(ctx context.Context, row model.AgentGeneration) (bool, error) {
	unlockKey, err := h.lockKey(ctx, row.Key)
	if err != nil {
		return false, err
	}
	defer unlockKey()
	if h.Current(row.Key, row.Generation) {
		return false, nil
	}
	writing, release := h.fence(ctx)
	defer release()
	bounded, cancel := context.WithTimeout(writing, agentWriteTimeout)
	defer cancel()
	if err := h.records.Disconnect(bounded, row.Key, row.Generation); err != nil {
		return false, err
	}
	return true, nil
}

// checkKeys closes the connection of every key among keys that is no active agent key any more,
// a unit of work of its own.
func (h *AgentHub) checkKeys(ctx context.Context, keys []uuid.UUID) {
	if len(keys) == 0 {
		return
	}
	we := wideevent.Begin(h.emitter, "agent.keys")
	defer we.Emit()
	unit := wideevent.NewContext(ctx, we)
	closed, rebound := 0, 0
	var failures []error
	var failed []uuid.UUID
	defer func() { h.retryChecks(ctx, failed) }()
	for _, id := range keys {
		closedFor, err := func() (string, error) {
			unlockKey, err := h.lockKey(unit, id)
			if err != nil {
				return "", err
			}
			defer unlockKey()
			reading, cancel := context.WithTimeout(unit, agentWriteTimeout) // its own, from the lock on
			defer cancel()
			reason, _, err := h.checkKey(reading, id)
			return reason, err
		}()
		if err != nil {
			failures = append(failures, err)
			failed = append(failed, id)
		}
		switch closedFor {
		case DisconnectRevoked:
			closed++
		case DisconnectRebound:
			rebound++
		}
	}
	we.Int("agents.checked", len(keys)).Int("agents.revoked", closed).Int("agents.rebound", rebound).Int("agents.check_failed", len(failed))
	if err := errors.Join(failures...); err != nil {
		we.Failure(err)
		return
	}
	we.Success()
}

// keyRefusedError is a connection the final key check closed, with the reason of its disconnect.
type keyRefusedError struct {
	reason string
	err    error
}

func (e *keyRefusedError) Error() string { return "the agent's key: " + e.err.Error() }
func (e *keyRefusedError) Unwrap() error { return e.err }

// checkKeyLocked closes the agent's connection unless its key is an active agent key bound to
// what it was admitted with, and answers
// why it closed it; the caller holds the key's lock. A failed read closes it too: with 4503 while
// the server does not lead (the dial is refused as at its start), else as checkKey does.
func (h *AgentHub) checkKeyLocked(ctx context.Context, key uuid.UUID) *keyRefusedError {
	reading, cancel := context.WithTimeout(ctx, agentWriteTimeout)
	defer cancel()
	closedFor, paused, err := h.checkKey(reading, key)
	if paused {
		h.closeCurrent(key, protocol.CloseNotLeader, "not the leader")
		return &keyRefusedError{reason: DisconnectUnchecked, err: err}
	}
	switch {
	case err != nil:
		wideevent.FromContext(ctx).Err("agent.key_error", err)
		return &keyRefusedError{reason: DisconnectUnchecked, err: err}
	case closedFor == DisconnectRevoked:
		return &keyRefusedError{reason: DisconnectRevoked, err: model.ErrNotFound}
	case closedFor == DisconnectRebound:
		return &keyRefusedError{reason: DisconnectRebound, err: errKeyRebound}
	}
	return nil
}

// checkKey closes the agent's current connection with 4401 unless its key is an active agent key,
// and with 1013 when the key's projects are no longer those it was admitted with (B175): the next
// hello takes the new ones. It answers why it closed one, "" for none; the caller holds the key's lock. A key it cannot read closes
// the connection with 1013 (B82): a check fails closed, and the agent dials again, its key read
// at the handshake. Not while the server does not lead: a paused leader keeps its agents (B81),
// and the resume's resynchronisation checks every key again; paused says so, decided once, and
// err then carries the leadership's error.
func (h *AgentHub) checkKey(ctx context.Context, id uuid.UUID) (closedFor string, paused bool, err error) {
	key, err := h.keys.ByID(ctx, id)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		if admitError := h.Admit(); admitError != nil {
			return "", true, errors.Join(admitError, err)
		}
		h.closeCurrent(id, protocol.CloseTryAgain, keyUncheckedReason)
		return "", false, err
	}
	if err == nil && key.Active() && key.Role == model.RoleAgent {
		if h.closeRebound(id, key.Projects) {
			return DisconnectRebound, false, nil
		}
		return "", false, nil
	}
	if h.observer != nil && (err != nil || key.Role == model.RoleAgent) {
		h.observer.Revoked(id) // an agent's key that was revoked or deleted: its runs end (B82)
	}
	if h.closeCurrent(id, protocol.CloseUnauthorized, "the agent's key was revoked") {
		return DisconnectRevoked, false, nil
	}
	return "", false, nil
}

// errKeyRebound is a key bound anew between the admission of a connection and its check.
var errKeyRebound = errors.New("the key's projects changed")

// sameKeyProjects says whether two bindings are the same; none (every project) is not the empty one.
func sameKeyProjects(one, other model.KeyProjects) bool {
	return (one == nil) == (other == nil) && slices.Equal(one, other)
}

// keyUncheckedReason closes a connection whose key could not be read.
const keyUncheckedReason = "the agent's key could not be checked; dial again"

// closeRebound closes the agent's current connection when it was admitted with other projects of
// its key than bound, and says whether it did.
func (h *AgentHub) closeRebound(key uuid.UUID, bound model.KeyProjects) bool {
	h.mutex.Lock()
	link, found := h.current[key]
	changed := found && !sameKeyProjects(link.scope.KeyProjects(), bound)
	if changed {
		link.rebound = true
	}
	h.mutex.Unlock()
	if !changed {
		return false
	}
	link.connection.Close(protocol.CloseTryAgain, "the key's projects changed; dial again")
	return true
}

// closeCurrent closes the agent's current connection with code and says whether it had one.
func (h *AgentHub) closeCurrent(key uuid.UUID, code int, reason string) bool {
	h.mutex.Lock()
	link, found := h.current[key]
	h.mutex.Unlock()
	if !found {
		return false
	}
	link.connection.Close(code, reason)
	return true
}

// retryChecks checks the keys whose check failed again after a backoff, until a check of them
// succeeds (B82): one retry is armed at most, none after ctx ended.
func (h *AgentHub) retryChecks(ctx context.Context, failed []uuid.UUID) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	if len(failed) == 0 {
		if len(h.retrying) == 0 {
			h.checkTries = 0
		}
		return
	}
	for _, key := range failed {
		h.retrying[key] = true
	}
	if h.checkArmed || ctx.Err() != nil {
		return
	}
	h.checkArmed = true
	h.checkTries++
	time.AfterFunc(retryBackoff(h.checkTries), func() {
		h.mutex.Lock()
		keys := slices.Collect(maps.Keys(h.retrying))
		clear(h.retrying)
		h.checkArmed = false
		h.mutex.Unlock()
		if ctx.Err() == nil {
			h.Check(keys...)
		}
	})
}

// Check queues keys for their check: an agent whose key was revoked loses its connection and its
// runs (B82). No key is dropped, however many wait.
func (h *AgentHub) Check(keys ...uuid.UUID) {
	h.mutex.Lock()
	for _, key := range keys {
		h.checking[key] = true
	}
	h.mutex.Unlock()
	signal(h.checked)
}

// waitingKeys takes the keys Check queued, in order.
func (h *AgentHub) waitingKeys() []uuid.UUID {
	h.mutex.Lock()
	keys := slices.Collect(maps.Keys(h.checking))
	clear(h.checking)
	h.mutex.Unlock()
	slices.SortFunc(keys, func(left, right uuid.UUID) int { return bytes.Compare(left[:], right[:]) })
	return keys
}

// knownKeys are the keys of every connected agent and of every agent that owns running runs: a
// resynchronisation checks them all, so a revocation the feed missed reaches an agent without a
// connection too (B82).
func (h *AgentHub) knownKeys() []uuid.UUID {
	keys := h.connectedKeys()
	if h.observer != nil {
		for _, owner := range h.observer.Owners() {
			if !slices.Contains(keys, owner) {
				keys = append(keys, owner)
			}
		}
	}
	slices.SortFunc(keys, func(left, right uuid.UUID) int { return bytes.Compare(left[:], right[:]) })
	return keys
}

func (h *AgentHub) connectedKeys() []uuid.UUID {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	keys := make([]uuid.UUID, 0, len(h.current))
	for key := range h.current {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(left, right uuid.UUID) int { return bytes.Compare(left[:], right[:]) })
	return keys
}

// Forget declares an agent gone (B85, the admin's forgetAgent): refused while it has a current
// connection (model.ErrConflict); the agent's lock keeps a hello from landing meanwhile, and the
// write is fenced.
func (h *AgentHub) Forget(ctx context.Context, key uuid.UUID) (*model.Agent, error) {
	unlockKey, err := h.lockKey(ctx, key)
	if err != nil {
		return nil, err
	}
	defer unlockKey()
	h.mutex.Lock()
	_, connected := h.current[key]
	h.mutex.Unlock()
	if connected {
		return nil, fmt.Errorf("forget agent %s: it is connected: %w", key, model.ErrConflict)
	}
	writing, release := h.fence(ctx)
	defer release()
	bounded, cancel := context.WithTimeout(writing, agentWriteTimeout)
	defer cancel()
	forgotten, err := h.records.Forget(bounded, key)
	if err != nil {
		return nil, err
	}
	named := []model.Agent{*forgotten}
	h.nameUnrecorded(named)
	if err := h.markUnknownProjects(ctx, named); err != nil {
		return nil, err
	}
	return &named[0], nil
}

// Reconciled ends the forgotten treatment of the agent's session once its forgotten hello's runs
// were given up (B85): one fenced, bounded write.
func (h *AgentHub) Reconciled(ctx context.Context, key, session uuid.UUID, forgottenAt time.Time) error {
	writing, release := h.fence(ctx)
	defer release()
	bounded, cancel := context.WithTimeout(writing, agentWriteTimeout)
	defer cancel()
	return h.records.Reconciled(bounded, key, session, forgottenAt)
}

// List answers the agents as the record knows them, the live resource agents' read.
func (h *AgentHub) List(ctx context.Context) ([]model.Agent, error) {
	agents, err := h.records.List(ctx)
	if err != nil {
		return nil, err
	}
	h.nameUnrecorded(agents)
	if err := h.markUnknownProjects(ctx, agents); err != nil {
		return nil, err
	}
	return agents, nil
}

// Close closes every agent connection at the server's stop (1001); no hello is admitted after.
// The agents dial again and find the next leader.
func (h *AgentHub) Close(context.Context) error {
	h.mutex.Lock()
	h.closed = true
	h.mutex.Unlock()
	h.dismissal.disarm()
	h.closeAll(closeGoingAway, "the server stops")
	return nil
}

// closeAll closes every agent's current connection with code, all at once: a connection whose
// close blocks holds back no other's.
func (h *AgentHub) closeAll(code int, reason string) {
	h.mutex.Lock()
	links := slices.Collect(maps.Values(h.current))
	h.mutex.Unlock()
	closeLinks(links, code, reason)
}

func closeLinks(links []*agentLink, code int, reason string) {
	var closing sync.WaitGroup
	for _, link := range links {
		closing.Go(func() {
			defer func() { _ = recover() }() // CON-001: a panic here only leaves this one open
			link.connection.Close(code, reason)
		})
	}
	closing.Wait()
}

// fence is the leadership's fence of a write, or ctx itself without one.
func (h *AgentHub) fence(ctx context.Context) (context.Context, context.CancelFunc) {
	if h.leader == nil {
		return ctx, func() {}
	}
	return h.leader.FenceContext(ctx)
}
