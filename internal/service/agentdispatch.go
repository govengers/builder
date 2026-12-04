package service

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// AgentDispatch gives the dispatcher's runs to the agents (EXECUTION=agent; design B83, B84): an
// implementation of Agents on the agent hub. A queued run waits, oldest first, until an agent has
// a free slot by the one formula of B84; the guarded assignment moves it to running on that
// agent's current session with its fence raised, and `assign` follows the commit on the agent's
// connection, numbered by the connection's sequence. The agent's `capacity` frames say its free
// slots; its `finished` writes the verdict guarded by the fence; a run that ended in the record
// gets `settled`. A welcome delivers again every running run of the agent's session that the
// agent does not hold.
type AgentDispatch struct {
	hub     *AgentHub
	runs    *RunService
	emitter wideevent.Emitter

	mutex   sync.Mutex
	ctx     context.Context //nolint:containedctx // Run's, which the writes it starts outlive their callers on
	agents  map[uuid.UUID]*dispatchedAgent
	waiting []waitingRun
	running map[uuid.UUID]assignment
	paused  bool
	retry   bool // a retry of the assignment is armed
}

// dispatchedAgent is an agent's current connection as the dispatch counts its slots (B84).
type dispatchedAgent struct {
	key        uuid.UUID
	generation int64
	session    uuid.UUID
	connection AgentConnection
	runs       int
	// free and seenSeq are the agent's last count; assigned the sequences sent since, pending the
	// assignments being written: its free slots are free less the assigned above seenSeq, less the
	// pending.
	free     int
	seenSeq  int64
	seq      int64
	assigned []int64
	pending  int
	// sending orders the frames sent to the agent: assign in the order of the commits.
	sending sync.Mutex
}

// assignment is a run an agent holds: its agent and fence.
type assignment struct {
	agent uuid.UUID
	fence int64
}

// The bounds of the dispatch's writes.
const (
	assignRetry       = time.Second
	agentFinishBudget = time.Minute
)

// AgentDispatchOptions configure an AgentDispatch; all are required.
type AgentDispatchOptions struct {
	AgentHub   *AgentHub
	RunService *RunService
	Emitter    wideevent.Emitter
}

// NewAgentDispatch checks the options and follows the hub's connections.
func NewAgentDispatch(options *AgentDispatchOptions) (*AgentDispatch, error) {
	if options == nil || options.AgentHub == nil || options.RunService == nil || options.Emitter == nil {
		return nil, errors.New("agent dispatch: AgentHub, RunService and Emitter are required")
	}
	dispatch := &AgentDispatch{
		hub: options.AgentHub, runs: options.RunService, emitter: options.Emitter,
		agents: map[uuid.UUID]*dispatchedAgent{}, running: map[uuid.UUID]assignment{},
	}
	options.AgentHub.SetObserver(dispatch)
	return dispatch, nil
}

// freeSlots is B84's formula: the free of the last count, less the assignments of the generation
// above its seenSeq, less those being written. The caller holds the mutex.
func (a *dispatchedAgent) freeSlots() int {
	unseen := 0
	for _, seq := range a.assigned {
		if seq > a.seenSeq {
			unseen++
		}
	}
	return a.free - unseen - a.pending
}

// Offer implements Agents: the run waits for an agent's free slot, oldest first.
func (d *AgentDispatch) Offer(run uuid.UUID, queuedAt time.Time) {
	d.mutex.Lock()
	_, held := d.running[run]
	if held || slices.ContainsFunc(d.waiting, func(waiting waitingRun) bool { return waiting.run == run }) {
		d.mutex.Unlock()
		return
	}
	position, _ := slices.BinarySearchFunc(d.waiting, waitingRun{run: run, queuedAt: queuedAt}, compareWaiting)
	d.waiting = slices.Insert(d.waiting, position, waitingRun{run: run, queuedAt: queuedAt})
	d.mutex.Unlock()
	d.assign()
}

// Withdraw implements Agents: a run that ended in the record leaves the queue, and its agent gets
// `settled` (B83).
func (d *AgentDispatch) Withdraw(run uuid.UUID, state model.RunState) {
	d.mutex.Lock()
	d.waiting = slices.DeleteFunc(d.waiting, func(waiting waitingRun) bool { return waiting.run == run })
	held, found := d.running[run]
	delete(d.running, run)
	agent := d.agents[held.agent]
	d.mutex.Unlock()
	if found && agent != nil {
		agent.send(protocol.Settled{Type: protocol.TypeSettled, Run: run, Fence: held.fence, State: string(state)})
	}
}

// Held implements Agents: nothing of an earlier execution holds a run back on the server.
func (*AgentDispatch) Held(uuid.UUID) bool { return false }

// Executing implements Agents: the runs the agents hold.
func (d *AgentDispatch) Executing() []uuid.UUID {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	runs := make([]uuid.UUID, 0, len(d.running))
	for run := range d.running {
		runs = append(runs, run)
	}
	return runs
}

// Unreadable implements Agents: the dispatch reads no run to execute it.
func (*AgentDispatch) Unreadable() []uuid.UUID { return nil }

// Keeps implements Agents: a running run with an agent waits for its agent (B85, B86).
func (*AgentDispatch) Keeps(run model.Run) bool { return run.AgentID != nil }

// Slots implements Agents: the agents' slots in use and in all.
func (d *AgentDispatch) Slots() (inUse, total int) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for _, agent := range d.agents {
		total += agent.runs
		inUse += agent.runs - max(agent.freeSlots(), 0)
	}
	return inUse, total
}

// Counts implements Agents.
func (d *AgentDispatch) Counts() (executing, waiting int) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return len(d.running), len(d.waiting)
}

// Pause implements Agents: a paused server assigns nothing (B81).
func (d *AgentDispatch) Pause(paused bool) {
	d.mutex.Lock()
	d.paused = paused
	d.mutex.Unlock()
	if !paused {
		d.assign()
	}
}

// Ready implements Agents.
func (*AgentDispatch) Ready() error { return nil }

// Reconcile implements Agents: the running runs of agents are the dispatch's to settle; it learns
// them from the record (B85, B86).
func (d *AgentDispatch) Reconcile(ctx, _ context.Context) []error {
	running, err := d.runs.InStates(ctx, model.RunStateRunning)
	if err != nil {
		return []error{err}
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for _, run := range running {
		if run.AgentID != nil {
			d.running[run.ID] = assignment{agent: *run.AgentID, fence: run.AssignmentFence}
		}
	}
	return nil
}

// Run implements Agents: the dispatch's writes run on ctx until it ends.
func (d *AgentDispatch) Run(ctx context.Context) error {
	d.mutex.Lock()
	d.ctx = ctx
	d.mutex.Unlock()
	d.assign()
	<-ctx.Done()
	return nil
}

// Stop implements Agents.
func (*AgentDispatch) Stop() {}

// assign gives every waiting run it can an agent with a free slot, oldest run first, the agent
// with the most free slots first; each assignment is written on a goroutine of its own.
func (d *AgentDispatch) assign() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.ctx == nil || d.paused || d.ctx.Err() != nil {
		return
	}
	for len(d.waiting) > 0 {
		agent := d.mostFree()
		if agent == nil {
			return
		}
		next := d.waiting[0]
		d.waiting = d.waiting[1:]
		agent.pending++
		ctx := d.ctx
		go d.write(ctx, agent, next)
	}
}

// mostFree is the agent with the most free slots, nil when none has one; the caller holds the
// mutex.
func (d *AgentDispatch) mostFree() *dispatchedAgent {
	var best *dispatchedAgent
	for _, agent := range d.agents {
		if free := agent.freeSlots(); free > 0 && (best == nil || free > best.freeSlots()) {
			best = agent
		}
	}
	return best
}

// write moves the run to running on the agent (one guarded, fenced write) and sends `assign`
// after the commit; a run that moved meanwhile is dropped, a failed write waits again.
func (d *AgentDispatch) write(ctx context.Context, agent *dispatchedAgent, waiting waitingRun) {
	we := wideevent.Begin(d.emitter, "run.assign")
	defer we.Emit()
	we.UUID("run.id", waiting.run).UUID("agent.key", agent.key).Int64("agent.generation", agent.generation)
	writing, release := d.hub.fence(wideevent.NewContext(ctx, we))
	defer release()
	bounded, cancel := context.WithTimeout(writing, recordAttemptTimeout)
	defer cancel()
	assigned, err := d.runs.Assign(bounded, waiting.run, agent.key, agent.session)
	d.mutex.Lock()
	agent.pending--
	if err != nil {
		if !errors.Is(err, model.ErrConflict) && !errors.Is(err, model.ErrNotFound) {
			position, _ := slices.BinarySearchFunc(d.waiting, waiting, compareWaiting)
			d.waiting = slices.Insert(d.waiting, position, waiting)
			d.retryLater()
		}
		d.mutex.Unlock()
		we.Failure(err)
		return
	}
	d.running[assigned.ID] = assignment{agent: agent.key, fence: assigned.AssignmentFence}
	agent.seq++
	frame := assignFrame(*assigned, agent.seq)
	agent.assigned = append(agent.assigned, agent.seq)
	agent.sending.Lock() // before the mutex is released: the frames go out in the order of the commits
	d.mutex.Unlock()
	err = agent.connection.Send(frame)
	agent.sending.Unlock()
	we.Int64("run.fence", assigned.AssignmentFence).Int64("assign.seq", frame.Seq).Err("assign.send_error", err).Success()
	d.assign()
}

// retryLater arms one retry of the assignment after assignRetry; the caller holds the mutex.
func (d *AgentDispatch) retryLater() {
	if d.retry {
		return
	}
	d.retry = true
	time.AfterFunc(assignRetry, func() {
		d.mutex.Lock()
		d.retry = false
		d.mutex.Unlock()
		d.assign()
	})
}

// assignFrame is the `assign` of a run (B83); seq 0 for welcome's.
func assignFrame(run model.Run, seq int64) protocol.Assign {
	return protocol.Assign{
		Type: protocol.TypeAssign, Run: run.ID, Fence: run.AssignmentFence, Seq: seq, Project: run.ProjectID, Commit: run.Commit,
		Tree: run.Tree, Image: run.Image, Command: run.Recipe.Command, Timeout: int64(run.Recipe.Timeout / time.Second),
		Manifest: []protocol.ManifestImage{{Reference: run.Image}}, Fixtures: []json.RawMessage{},
	}
}

// send writes a frame to the agent in order with its assignments; a failed send ends nothing here:
// the agent learns the state again at its next welcome.
func (a *dispatchedAgent) send(frame any) {
	a.sending.Lock()
	defer a.sending.Unlock()
	_ = a.connection.Send(frame)
}

// Connected implements AgentObserver: the agent's current connection, with no free slot until its
// first `capacity` (B84), and the running runs of its session it does not hold, which welcome
// delivers again (B83, B86).
func (d *AgentDispatch) Connected(ctx context.Context, key uuid.UUID, generation int64, hello model.AgentConnection, connection AgentConnection) ([]protocol.Assign, error) {
	reading, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	running, err := d.runs.RunningOfAgent(reading, key)
	if err != nil {
		return nil, err
	}
	assignments := []protocol.Assign{}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.agents[key] = &dispatchedAgent{key: key, generation: generation, session: hello.Session, connection: connection, runs: hello.Capacity}
	for _, run := range running {
		d.running[run.ID] = assignment{agent: key, fence: run.AssignmentFence}
		if run.AgentSession != nil && *run.AgentSession == hello.Session && !slices.Contains(hello.Holding, run.ID) {
			assignments = append(assignments, assignFrame(run, 0))
		}
	}
	return assignments, nil
}

// Disconnected implements AgentObserver: the agent's slots go with its connection; its runs stay
// its own (B85).
func (d *AgentDispatch) Disconnected(key uuid.UUID, generation int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if agent, found := d.agents[key]; found && agent.generation == generation {
		delete(d.agents, key)
	}
}

// Received implements AgentObserver: the frames of a current connection.
func (d *AgentDispatch) Received(key uuid.UUID, generation int64, frameType string, frame []byte) {
	switch frameType {
	case protocol.TypeCapacity:
		var capacity protocol.CapacityReport
		if protocol.Decode(frame, &capacity) == nil {
			d.counted(key, generation, capacity)
		}
	case protocol.TypeFinished:
		var finished protocol.Finished
		if protocol.Decode(frame, &finished) == nil {
			d.mutex.Lock()
			ctx := d.ctx
			d.mutex.Unlock()
			if ctx != nil {
				go d.finish(ctx, key, generation, finished)
			}
		}
	}
}

// counted takes an agent's count of its slots (B84) and assigns what it frees.
func (d *AgentDispatch) counted(key uuid.UUID, generation int64, capacity protocol.CapacityReport) {
	d.mutex.Lock()
	agent, found := d.agents[key]
	if found && agent.generation == generation {
		agent.runs, agent.free, agent.seenSeq = capacity.Runs, capacity.Free, max(agent.seenSeq, capacity.SeenSeq)
		agent.assigned = slices.DeleteFunc(agent.assigned, func(seq int64) bool { return seq <= agent.seenSeq })
	}
	d.mutex.Unlock()
	d.assign()
}

// finish records an agent's verdict guarded by its fence (B83, B86), tried again with backoff
// while the connection is the agent's current one, within agentFinishBudget; the agent sends it
// again after its next reconnect until `settled`.
func (d *AgentDispatch) finish(ctx context.Context, key uuid.UUID, generation int64, finished protocol.Finished) {
	we := wideevent.Begin(d.emitter, "run.agent_finish")
	defer we.Emit()
	we.UUID("run.id", finished.Run).UUID("agent.key", key).Int64("run.fence", finished.Fence).String("run.verdict", finished.Outcome.Verdict)
	budget, cancel := context.WithTimeout(wideevent.NewContext(ctx, we), agentFinishBudget)
	defer cancel()
	outcome := model.Outcome{Verdict: model.Verdict(finished.Outcome.Verdict), ExitCode: finished.Outcome.ExitCode, Summary: finished.Outcome.Summary}
	attempts, err := retry(budget, func() error {
		if !d.hub.Current(key, generation) {
			return errAgentGone
		}
		writing, release := d.hub.fence(budget)
		defer release()
		attempt, cancelAttempt := context.WithTimeout(writing, recordAttemptTimeout)
		defer cancelAttempt()
		_, err := d.runs.FinishOnAgent(attempt, finished.Run, finished.Fence, outcome, finished.Digest)
		return err
	}, func(err error) bool { return finalError(err) || errors.Is(err, errAgentGone) })
	we.Int("run.finish_attempts", attempts)
	if err != nil {
		we.Failure(err)
		return
	}
	we.Success()
}

// errAgentGone is a write for a connection that is no agent's current one any more.
var errAgentGone = errors.New("the agent's connection ended")
