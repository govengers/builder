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
// slots; its `finished` writes the verdict guarded by its agent and fence; a run that ended in the
// record gets `settled`. A welcome waits for the agent's assignments in flight and then delivers
// again every running run of the agent's session that the agent does not hold.
type AgentDispatch struct {
	hub     *AgentHub
	runs    *RunService
	emitter wideevent.Emitter

	mutex   sync.Mutex
	ctx     context.Context //nolint:containedctx // Run's, which the writes it starts outlive their callers on
	agents  map[uuid.UUID]*dispatchedAgent
	waiting []waitingRun
	running map[uuid.UUID]assignment
	// writing are the runs whose assignment is being written, by agent; inflight counts them per
	// agent, and drained is closed (and replaced) whenever one of them ends.
	writing  map[uuid.UUID]uuid.UUID
	inflight map[uuid.UUID]int
	drained  chan struct{}
	// ended are the runs among writing that the record ended meanwhile: their assign is never sent.
	ended map[uuid.UUID]bool
	// verdicts are the agents' verdicts not written yet, tried again at the resume (B81).
	verdicts map[uuid.UUID]pendingVerdict
	paused   bool
	retry    bool // a retry of the assignment is armed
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

// pendingVerdict is an agent's `finished` whose write did not succeed yet, and its connection.
type pendingVerdict struct {
	key        uuid.UUID
	generation int64
	finished   protocol.Finished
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
		writing: map[uuid.UUID]uuid.UUID{}, inflight: map[uuid.UUID]int{}, drained: make(chan struct{}),
		ended: map[uuid.UUID]bool{}, verdicts: map[uuid.UUID]pendingVerdict{},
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
	_, written := d.writing[run]
	if held || written || slices.ContainsFunc(d.waiting, func(waiting waitingRun) bool { return waiting.run == run }) {
		d.mutex.Unlock()
		return
	}
	position, _ := slices.BinarySearchFunc(d.waiting, waitingRun{run: run, queuedAt: queuedAt}, compareWaiting)
	d.waiting = slices.Insert(d.waiting, position, waitingRun{run: run, queuedAt: queuedAt})
	d.mutex.Unlock()
	d.assign()
}

// Withdraw implements Agents: a run that ended in the record leaves the queue, and its agent gets
// `settled` (B83); one whose assignment is being written is marked, so its assign is never sent.
func (d *AgentDispatch) Withdraw(run uuid.UUID, state model.RunState) {
	d.mutex.Lock()
	d.waiting = slices.DeleteFunc(d.waiting, func(waiting waitingRun) bool { return waiting.run == run })
	if _, written := d.writing[run]; written {
		d.ended[run] = true
	}
	delete(d.verdicts, run)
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

// Resumed implements Agents: after a pause the assignments are read again from the record (B81).
// A run that went to running on a connected agent's session while the commit's answer was lost is
// delivered now, before anything is dispatched again; the verdicts not written yet are tried again.
func (d *AgentDispatch) Resumed(ctx context.Context) []error {
	running, err := d.runs.InStates(ctx, model.RunStateRunning)
	if err != nil {
		return []error{err}
	}
	type delivery struct {
		agent *dispatchedAgent
		run   model.Run
	}
	var deliveries []delivery
	d.mutex.Lock()
	known := d.running
	d.running = map[uuid.UUID]assignment{}
	for _, run := range running {
		if run.AgentID == nil {
			continue
		}
		d.running[run.ID] = assignment{agent: *run.AgentID, fence: run.AssignmentFence}
		d.waiting = slices.DeleteFunc(d.waiting, func(waiting waitingRun) bool { return waiting.run == run.ID })
		agent := d.agents[*run.AgentID]
		_, delivered := known[run.ID]
		_, written := d.writing[run.ID]
		if !delivered && !written && agent != nil && run.AgentSession != nil && *run.AgentSession == agent.session {
			deliveries = append(deliveries, delivery{agent: agent, run: run})
		}
	}
	verdicts := make([]pendingVerdict, 0, len(d.verdicts))
	for _, verdict := range d.verdicts {
		verdicts = append(verdicts, verdict)
	}
	ctxRun := d.ctx
	d.mutex.Unlock()
	for _, next := range deliveries {
		d.deliver(next.agent, next.run)
	}
	if ctxRun != nil {
		for _, verdict := range verdicts {
			go d.finish(ctxRun, verdict.key, verdict.generation, verdict.finished)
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
		d.writing[next.run] = agent.key
		d.inflight[agent.key]++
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

// written ends an assignment's write; the caller holds the mutex. It says whether the record
// ended the run meanwhile.
func (d *AgentDispatch) written(agent *dispatchedAgent, run uuid.UUID) (ended bool) {
	agent.pending--
	ended = d.ended[run]
	delete(d.ended, run)
	delete(d.writing, run)
	if d.inflight[agent.key]--; d.inflight[agent.key] <= 0 {
		delete(d.inflight, agent.key)
	}
	close(d.drained)
	d.drained = make(chan struct{})
	return ended
}

// write moves the run to running on the agent (one guarded, fenced write) and sends `assign`
// after the commit, on the agent's connection if it is still the current one (else the next
// welcome delivers it); a run the record ended meanwhile is never sent, a run that moved is
// dropped, a failed write waits again.
func (d *AgentDispatch) write(ctx context.Context, agent *dispatchedAgent, waiting waitingRun) {
	we := wideevent.Begin(d.emitter, "run.assign")
	defer we.Emit()
	we.UUID("run.id", waiting.run).UUID("agent.key", agent.key).Int64("agent.generation", agent.generation)
	ctx = wideevent.NewContext(ctx, we)
	writing, release := d.hub.fence(ctx)
	defer release()
	bounded, cancel := context.WithTimeout(writing, recordAttemptTimeout)
	defer cancel()
	assigned, err := d.runs.Assign(bounded, waiting.run, agent.key, agent.session)
	if errors.Is(err, model.ErrConflict) {
		// A commit whose answer was lost (a pause, a cut connection) shows as a conflict on the
		// next try: the record says whether the run is this agent's.
		assigned, err = d.assignedBefore(ctx, waiting.run, agent)
	}
	d.mutex.Lock()
	ended := d.written(agent, waiting.run)
	switch {
	case err != nil:
		if !errors.Is(err, model.ErrConflict) && !errors.Is(err, model.ErrNotFound) {
			position, _ := slices.BinarySearchFunc(d.waiting, waiting, compareWaiting)
			d.waiting = slices.Insert(d.waiting, position, waiting)
			d.retryLater()
		}
		d.mutex.Unlock()
		we.Failure(err)
		return
	case ended:
		d.mutex.Unlock()
		we.Bool("assign.ended_meanwhile", true).Success() // B83: no assign for a run that ended
		d.assign()
		return
	}
	if _, delivered := d.running[assigned.ID]; delivered {
		d.mutex.Unlock()
		we.Bool("assign.delivered_before", true).Success()
		return
	}
	d.running[assigned.ID] = assignment{agent: agent.key, fence: assigned.AssignmentFence}
	if d.agents[agent.key] != agent {
		d.mutex.Unlock()
		we.Bool("assign.in_welcome", true).Success() // the connection went: its successor's welcome delivers it
		d.assign()
		return
	}
	seq := d.sendAssign(agent, *assigned)
	we.Int64("run.fence", assigned.AssignmentFence).Int64("assign.seq", seq).Success()
	d.assign()
}

// assignedBefore answers the run if the record shows it running on the agent's session, as an
// assignment whose answer was lost left it; model.ErrConflict otherwise.
func (d *AgentDispatch) assignedBefore(ctx context.Context, id uuid.UUID, agent *dispatchedAgent) (*model.Run, error) {
	reading, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	run, err := d.runs.ByID(reading, id)
	switch {
	case err != nil:
		return nil, err
	case run.State == model.RunStateRunning && run.AgentID != nil && *run.AgentID == agent.key &&
		run.AgentSession != nil && *run.AgentSession == agent.session:
		return run, nil
	}
	return nil, model.ErrConflict
}

// sendAssign numbers the run's assign with the agent's next sequence and sends it; the caller
// holds the mutex, which sendAssign releases once the frame's turn is taken, so the frames go out
// in the order of the commits. A send that fails closes the connection: the agent dials again
// and its welcome delivers the run.
func (d *AgentDispatch) sendAssign(agent *dispatchedAgent, run model.Run) int64 {
	agent.seq++
	frame := assignFrame(run, agent.seq)
	agent.assigned = append(agent.assigned, agent.seq)
	agent.sending.Lock()
	d.mutex.Unlock()
	defer agent.sending.Unlock()
	if err := agent.connection.Send(frame); err != nil {
		agent.connection.Close(closeInternalError, "an assignment could not be sent")
	}
	return frame.Seq
}

// deliver sends the assign of a run the record shows on the agent's session, if the agent's
// connection is still current.
func (d *AgentDispatch) deliver(agent *dispatchedAgent, run model.Run) {
	d.mutex.Lock()
	if d.agents[agent.key] != agent {
		d.mutex.Unlock()
		return
	}
	d.sendAssign(agent, run)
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
// first `capacity` (B84). It waits until no assignment of the agent is being written, so every
// assignment committed so far is in the record it reads: welcome delivers again the running runs
// of the agent's session it does not hold (B83, B86), and `settled` follows for every run it holds
// that ended or went to another assignment (B86).
func (d *AgentDispatch) Connected(ctx context.Context, key uuid.UUID, generation int64, hello model.AgentConnection, connection AgentConnection) (AgentWelcome, error) {
	d.mutex.Lock()
	for d.inflight[key] > 0 {
		drained := d.drained
		d.mutex.Unlock()
		select {
		case <-drained:
		case <-ctx.Done():
			return AgentWelcome{}, ctx.Err()
		}
		d.mutex.Lock()
	}
	d.agents[key] = &dispatchedAgent{key: key, generation: generation, session: hello.Session, connection: connection, runs: hello.Capacity}
	d.mutex.Unlock()
	reading, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	running, err := d.runs.RunningOfAgent(reading, key)
	if err != nil {
		return AgentWelcome{}, err
	}
	settled, err := d.settledOfHeld(reading, key, hello.Holding, running)
	if err != nil {
		return AgentWelcome{}, err
	}
	welcome := AgentWelcome{Assignments: []protocol.Assign{}, Settled: settled}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for _, run := range running {
		d.running[run.ID] = assignment{agent: key, fence: run.AssignmentFence}
		held := slices.ContainsFunc(hello.Holding, func(held model.HeldRun) bool { return held.Run == run.ID })
		if run.AgentSession != nil && *run.AgentSession == hello.Session && !held {
			welcome.Assignments = append(welcome.Assignments, assignFrame(run, 0))
		}
	}
	return welcome, nil
}

// settledOfHeld answers `settled` for each run the agent holds that the record shows ended, or
// under another agent or assignment: its `settled` was lost with an earlier connection (B86).
func (d *AgentDispatch) settledOfHeld(ctx context.Context, key uuid.UUID, holding []model.HeldRun, running []model.Run) ([]protocol.Settled, error) {
	settled := []protocol.Settled{}
	for _, held := range holding {
		if slices.ContainsFunc(running, func(run model.Run) bool { return run.ID == held.Run && run.AssignmentFence == held.Fence }) {
			continue
		}
		run, err := d.runs.ByID(ctx, held.Run)
		switch {
		case errors.Is(err, model.ErrNotFound):
			continue // slice C reports it (agent.unknown_run)
		case err != nil:
			return nil, err
		}
		if frame, done := settledOf(*run, key, held.Fence); done {
			settled = append(settled, frame)
		}
	}
	return settled, nil
}

// settledOf is the `settled` of a report of the agent under fence about run, if the record has
// moved past that assignment: the run ended, or it runs under another agent or fence.
func settledOf(run model.Run, key uuid.UUID, fence int64) (protocol.Settled, bool) {
	ours := run.State == model.RunStateRunning && run.AgentID != nil && *run.AgentID == key && run.AssignmentFence == fence
	ended := run.State == model.RunStateFinished || run.State == model.RunStateCancelled
	if ours || (!ended && run.AssignmentFence <= fence) {
		return protocol.Settled{}, false
	}
	return protocol.Settled{Type: protocol.TypeSettled, Run: run.ID, Fence: fence, State: string(run.State)}, true
}

// Disconnected implements AgentObserver: the agent's slots go with its connection; its runs stay
// its own (B85); its verdicts not written yet come again after its reconnect (B86).
func (d *AgentDispatch) Disconnected(key uuid.UUID, generation int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if agent, found := d.agents[key]; found && agent.generation == generation {
		delete(d.agents, key)
	}
	for run, verdict := range d.verdicts {
		if verdict.key == key && verdict.generation == generation {
			delete(d.verdicts, run)
		}
	}
}

// Received implements AgentObserver: the frames of a current connection. A capacity or finished
// that does not decode is an error: the connection closes with 1007 (B82).
func (d *AgentDispatch) Received(key uuid.UUID, generation int64, frameType string, frame []byte) error {
	switch frameType {
	case protocol.TypeCapacity:
		var capacity protocol.CapacityReport
		if err := protocol.Decode(frame, &capacity); err != nil {
			return err
		}
		d.counted(key, generation, capacity)
	case protocol.TypeFinished:
		var finished protocol.Finished
		if err := protocol.Decode(frame, &finished); err != nil {
			return err
		}
		d.mutex.Lock()
		ctx := d.ctx
		d.mutex.Unlock()
		if ctx != nil {
			go d.finish(ctx, key, generation, finished)
		}
	}
	return nil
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

// finish records an agent's verdict guarded by its agent and fence (B83, B86), tried again with
// backoff while the connection is the agent's current one, within agentFinishBudget; a verdict
// still not written then is kept and tried again at the resume (B81), and the agent sends it again
// after its next reconnect until `settled`. A verdict of an assignment the record has moved past
// (a repeated `finished`) is answered `settled`.
func (d *AgentDispatch) finish(ctx context.Context, key uuid.UUID, generation int64, finished protocol.Finished) {
	we := wideevent.Begin(d.emitter, "run.agent_finish")
	defer we.Emit()
	we.UUID("run.id", finished.Run).UUID("agent.key", key).Int64("run.fence", finished.Fence).String("run.verdict", finished.Outcome.Verdict)
	ctx = wideevent.NewContext(ctx, we)
	d.mutex.Lock()
	delete(d.verdicts, finished.Run)
	d.mutex.Unlock()
	budget, cancel := context.WithTimeout(ctx, agentFinishBudget)
	defer cancel()
	verdict := model.AgentVerdict{
		Agent: key, Fence: finished.Fence, Digest: finished.Digest,
		Outcome: model.Outcome{Verdict: model.Verdict(finished.Outcome.Verdict), ExitCode: finished.Outcome.ExitCode, Summary: finished.Outcome.Summary},
	}
	attempts, err := retry(budget, func() error {
		if !d.hub.Current(key, generation) {
			return errAgentGone
		}
		writing, release := d.hub.fence(budget)
		defer release()
		attempt, cancelAttempt := context.WithTimeout(writing, recordAttemptTimeout)
		defer cancelAttempt()
		_, err := d.runs.FinishOnAgent(attempt, finished.Run, verdict)
		return err
	}, func(err error) bool { return finalError(err) || errors.Is(err, errAgentGone) })
	we.Int("run.finish_attempts", attempts)
	switch {
	case err == nil:
		we.Success()
	case errors.Is(err, model.ErrConflict):
		d.settleRepeated(ctx, key, generation, finished)
		we.Bool("run.finish_repeated", true).Success()
	case errors.Is(err, errAgentGone) || ctx.Err() != nil:
		we.Failure(err)
	default:
		if d.hub.Current(key, generation) {
			d.mutex.Lock()
			d.verdicts[finished.Run] = pendingVerdict{key: key, generation: generation, finished: finished}
			d.mutex.Unlock()
		}
		we.Bool("run.finish_kept", true).Failure(err)
	}
}

// settleRepeated answers a `finished` the record refused with `settled`, if the record has moved
// past its assignment (B86); a report of another agent's run is answered nothing.
func (d *AgentDispatch) settleRepeated(ctx context.Context, key uuid.UUID, generation int64, finished protocol.Finished) {
	reading, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	run, err := d.runs.ByID(reading, finished.Run)
	if err != nil {
		wideevent.FromContext(ctx).Err("run.settle_error", err)
		return
	}
	frame, done := settledOf(*run, key, finished.Fence) // another agent's running run: nothing to settle

	if !done {
		return
	}
	d.mutex.Lock()
	agent, found := d.agents[key]
	d.mutex.Unlock()
	if found && agent.generation == generation {
		agent.send(frame)
	}
}

// errAgentGone is a write for a connection that is no agent's current one any more.
var errAgentGone = errors.New("the agent's connection ended")
