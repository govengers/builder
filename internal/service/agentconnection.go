package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// dispatchedAgent is an agent's current connection as the dispatch counts its slots (B84) and
// delivers its runs.
type dispatchedAgent struct {
	key        uuid.UUID
	generation int64
	session    uuid.UUID
	projects   model.AgentProjects // the hello's (B158)
	partFiles  bool                // the hello's (B168)
	connection AgentConnection
	runs       int
	// draining is an agent that takes no assignment any more (B153); confirmed that `drained` went
	// to this connection, confirming that the record is being read for it; writes counts the ended
	// writes of the agent's assignments.
	draining, confirmed, confirming bool
	// noRoom is an agent that offers no slot for lack of free space (B172): it takes no new work
	// while it says so, and what it holds goes on.
	noRoom bool
	// roomSince is when it last had room again: its pulls stood still until then.
	roomSince time.Time
	writes    int
	// free and seenSeq are the agent's last count; assigned the sequences sent since, pending the
	// assignments being written: its free slots are free less the assigned above seenSeq, less the
	// pending. delivered are the runs this connection has: assigned on it, in its welcome, or held.
	free      int
	seenSeq   int64
	seq       int64
	assigned  []int64
	pending   int
	delivered deliveries
	// sending orders the frames sent to the agent: assign in the order of the commits, nothing
	// before the welcome (early waits until opened).
	sending sync.Mutex
	opened  bool
	early   []any
	// welcomed is opened as the dispatch's mutex guards it: before it nothing says `drained`, which
	// would wait among the early frames and go out whatever became of the leadership meanwhile.
	welcomed bool
	// greeting is set until the welcome is made: it delivers what the connection lacks.
	greeting bool
}

// deliveries are the assignments a connection has, each at the fence it was sent or holds: a
// raised fence is another assign, which the connection has yet to get.
type deliveries map[uuid.UUID]int64

func (d deliveries) has(id uuid.UUID, fence int64) bool {
	given, found := d[id]
	return found && given == fence
}

// agentWelcomeWait bounds a welcome's wait for the agent's assignments in flight: within the 2 s
// in which the agent expects its welcome (B82).
const agentWelcomeWait = 1500 * time.Millisecond

// errNotConfirmed is a welcome read while the leadership was not confirmed (B162): the dial closes
// with 1013 and the agent dials again.
var errNotConfirmed = errors.New("the server has not confirmed that it leads")

// errAssignmentsInFlight is a welcome that could not wait for the agent's assignments in flight:
// the dial closes with 1013 and the agent dials again.
var errAssignmentsInFlight = errors.New("the agent's assignments are still being written")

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

// busySlots are the agent's slots that are not free; the caller holds the mutex.
func (a *dispatchedAgent) busySlots() int { return a.runs - a.freeSlots() }

// settledFrame is the `settled` of a run's assignment of one fence.
func settledFrame(run uuid.UUID, fence int64, state model.RunState, promote bool) protocol.Settled {
	return protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: fence, State: string(state), Promote: promote}
}

// untold is an assignment whose `settled` waits for a confirmed leadership. Only which one is
// kept: what the frame says is decided from the record then, since the record may have changed.
type untold struct {
	agent      *dispatchedAgent
	assignment uuid.UUID
	fence      int64
}

// keepUntold keeps one, once; the caller holds the mutex.
func (d *AgentDispatch) keepUntold(one untold) {
	if !slices.Contains(d.untold, one) {
		d.untold = append(d.untold, one)
	}
}

// decideUntold sends the `settled` that waited for a confirmed leadership, each decided by what the
// record shows now; one the record shows held again is dropped. One that cannot be read, or whose
// read a pause overtook, stays and is tried again with backoff; so is every one of a pass that
// panicked.
func (d *AgentDispatch) decideUntold() {
	var kept []untold
	defer func() { // CON-001
		if recovered := recover(); recovered != nil {
			we := wideevent.Begin(d.emitter, "agent.settle.panic")
			we.Failure(fmt.Errorf("panic: %v\n%s", recovered, debug.Stack()))
			we.Emit()
			d.mutex.Lock()
			defer d.mutex.Unlock()
			d.retryUntold(kept) // one sent before the panic is sent again, which the agent takes
		}
	}()
	d.mutex.Lock()
	ctx, pauses := d.ctx, d.pauses
	if d.paused || d.stopped || ctx == nil || ctx.Err() != nil {
		d.mutex.Unlock()
		return // the pause's end decides them
	}
	// Only for connections that are still their agents' current one: another connection's welcome
	// answers the assignment anew.
	kept = slices.DeleteFunc(d.untold, func(one untold) bool { return d.agents[one.agent.key] != one.agent })
	d.untold = nil
	d.mutex.Unlock()
	var again []untold
	var failed error
	for _, one := range kept {
		frame, run, err := d.settledAnew(ctx, one)
		if err != nil {
			failed = err
		}
		switch {
		case err != nil || d.unconfirmedSince(pauses):
			again = append(again, one)
		case frame != nil:
			d.tell(one.agent, pauses, *frame, run)
		}
	}
	d.sayUnread(failed)
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if len(again) == 0 {
		d.untoldTries = 0
		return
	}
	d.retryUntold(again)
}

// retryUntold keeps them again and arms the next pass; the caller holds the mutex.
func (d *AgentDispatch) retryUntold(again []untold) {
	for _, one := range again {
		d.keepUntold(one)
	}
	d.untoldTries++
	if d.untoldArmed || d.stopped {
		return
	}
	d.untoldArmed = true
	d.untoldStop = d.afterFunc(retryBackoff(d.untoldTries), func() {
		d.mutex.Lock()
		d.untoldArmed, d.untoldStop = false, nil
		d.mutex.Unlock()
		d.decideUntold()
	})
}

// sayUnread says why a kept `settled` could not be decided: each changed reason once, not once per
// pass; a pass that read everything forgets it.
func (d *AgentDispatch) sayUnread(failed error) {
	reason := ""
	if failed != nil {
		reason = failed.Error()
	}
	d.mutex.Lock()
	said := d.untoldSaid
	d.untoldSaid = reason
	d.mutex.Unlock()
	if failed == nil || reason == said {
		return
	}
	we := wideevent.Begin(d.emitter, "agent.settle")
	we.Bool("degraded", true).Failure(failed)
	we.Emit()
}

// settledAnew is the `settled` the record owes now for one, with the row that says so: nil while
// the agent holds the assignment under that fence.
func (d *AgentDispatch) settledAnew(ctx context.Context, one untold) (*protocol.Settled, *model.Run, error) {
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	frame := protocol.Settled{Type: protocol.TypeSettled, Assignment: one.assignment, Fence: one.fence}
	run, _, err := d.readEnd(reading, one.assignment)
	switch {
	case errors.Is(err, model.ErrNotFound):
		return &frame, nil, nil
	case err != nil:
		return nil, nil, err
	}
	held, err := d.stillHeld(reading, *run, one)
	if err != nil || held {
		return nil, nil, err
	}
	frame.State = string(run.State)
	return &frame, run, nil
}

// stillHeld says whether the record, which reads as run, shows the agent of one to hold that
// assignment under its fence: a run names its agent, a build's or unit's assignment is read.
func (d *AgentDispatch) stillHeld(ctx context.Context, run model.Run, one untold) (bool, error) {
	switch {
	case run.State != model.RunStateRunning:
		return false, nil
	case run.AgentID != nil:
		return *run.AgentID == one.agent.key && run.Fence() == one.fence, nil
	case d.readAssignment == nil:
		return false, nil
	}
	assignment, err := d.readAssignment(ctx, one.assignment)
	if errors.Is(err, model.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return assignment.Held() && assignment.Agent == one.agent.key && assignment.Fence == one.fence, nil
}

// unconfirmedSince says whether, with standbys, the server paused since pauses or is paused: what
// was read then is not confirmed yet.
func (d *AgentDispatch) unconfirmedSince(pauses int) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.overtaken(pauses)
}

// overtaken says whether what was read since pauses does not count (B162): with standbys the
// leadership is not confirmed now, or a pause began since. The caller holds the mutex.
func (d *AgentDispatch) overtaken(pauses int) bool {
	return (d.paused || d.pauses != pauses) && d.hub.standbys
}

func (d *AgentDispatch) pausesSoFar() int {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.pauses
}

// send writes a frame to the agent in order with its assignments, or keeps it until the welcome
// went out.
func (a *dispatchedAgent) send(frame any) {
	a.sending.Lock()
	defer a.sending.Unlock()
	a.sendLocked(frame)
}

// sendLocked is send under the sending lock. A send that fails closes the connection: the agent
// dials again, and its welcome delivers what it lacks.
func (a *dispatchedAgent) sendLocked(frame any) {
	if !a.opened {
		a.early = append(a.early, frame)
		return
	}
	if err := a.connection.Send(frame); err != nil {
		a.connection.Close(closeInternalError, "a frame could not be sent")
	}
}

// open is called once the welcome went out: the frames kept meanwhile follow it.
func (a *dispatchedAgent) open() {
	a.sending.Lock()
	defer a.sending.Unlock()
	a.opened = true
	early := a.early
	a.early = nil
	for _, frame := range early {
		a.sendLocked(frame)
	}
}

// Connected implements AgentObserver: the agent's current connection, with no free slot until its
// first `capacity` (B84). The replaced connection's slots go at once; it waits, at most
// agentWelcomeWait, until no assignment of the agent is being written, so every assignment
// committed so far is in the record it reads: welcome delivers again the running runs of the
// agent's session it does not hold (B83, B86), but none the record ended meanwhile, and `settled`
// follows for every run it holds that ended or went to another assignment (B86). Frames for the
// connection wait until AgentWelcome.Sent.
func (d *AgentDispatch) Connected(ctx context.Context, key uuid.UUID, generation int64, hello model.AgentConnection, connection AgentConnection) (AgentWelcome, error) {
	d.mutex.Lock()
	delete(d.agents, key) // the replaced connection takes no assignment while this one waits
	d.forgetTurnedAway(key)
	d.disarmGrace(key)
	d.mutex.Unlock()
	d.assign() // the waits for its images are bounded from now, whatever the new one sends
	defer d.beginRead()()
	pauses := d.pausesSoFar()
	if err := d.promiseGrace(ctx); err != nil { // before a welcome tells a fence of it
		return AgentWelcome{}, err
	}
	if err := d.awaitAssignments(ctx, key); err != nil {
		return AgentWelcome{}, err
	}
	agent := &dispatchedAgent{
		key: key, generation: generation, session: hello.Session, projects: hello.Projects, partFiles: hello.PartFiles, connection: connection, runs: hello.Capacity, draining: hello.Draining, noRoom: hello.NoRoom, delivered: deliveries{},
		greeting: true,
	}
	d.mutex.Lock()
	d.enterConnection(agent, hello)
	before := d.heldBefore(key)
	d.mutex.Unlock()
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	running, err := d.runningOf(reading, key)
	if err != nil {
		return AgentWelcome{}, err
	}
	units, err := d.heldUnitsOf(reading, key)
	if err != nil {
		return AgentWelcome{}, err
	}
	held := heldBy(running, units)
	actions := reconcileHello(hello, held)
	refuseForeign(hello.Projects, d.projectsOfRuns(running), heldBy(running, units), &actions)
	assignments := d.welcomeAssignments(agent, before, hello, heldRecord{running: running, units: units}, actions)
	settled, records, err := d.settledOfHeld(reading, key, append(slices.Clone(hello.Holding), hello.Abandoned...), held)
	if err != nil {
		return AgentWelcome{}, err
	}
	// a welcome names what the agent may forget: the agent dials again once the server leads
	if d.unconfirmedSince(pauses) {
		return AgentWelcome{}, errNotConfirmed
	}
	welcome := AgentWelcome{Assignments: assignments, Sent: func() { d.welcomeSent(agent) }}
	welcome.Settled = d.welcomeSettled(agent, settled, records, hello.Abandoned)
	d.act(key, generation, actions)
	d.deliverLacking() // what was registered after the welcome's read follows the welcome
	return welcome, nil
}

// welcomeSettled answers the welcome's `settled` frames that go with it; the others follow once
// their logs are here, and an abandoned pair's log is gone.
func (d *AgentDispatch) welcomeSettled(
	agent *dispatchedAgent, settled []protocol.Settled, records map[uuid.UUID]*model.Run, abandoned []model.HeldRun,
) []protocol.Settled {
	asks := []func(){}
	defer func() { // once unlocked
		for _, ask := range asks {
			ask()
		}
	}()
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return slices.DeleteFunc(settled, func(frame protocol.Settled) bool {
		pair := settlePair{agent: agent.key, assignment: frame.Assignment, fence: frame.Fence}
		entry, run := d.settles[pair], records[frame.Assignment]
		gone := slices.ContainsFunc(abandoned, func(one model.HeldRun) bool { return one.Run == frame.Assignment && one.Fence == frame.Fence })
		if entry != nil && entry.connection == agent.generation && entry.outcome && !gone && run != nil && !anothers(*run, agent.key, frame.Fence) {
			entry.generation = logGeneration(run, frame.Fence)
			if d.lacks(pair, entry) {
				asks = append(asks, d.due(agent, frame, run))
				return true
			}
		}
		d.forgetSettlement(pair)
		return false
	})
}

// enterConnection makes the connection its agent's current one. The outcomes its hello reports are
// entered before anything can see it, a withdrawal or a reconciliation (B163). The caller holds
// the mutex.
func (d *AgentDispatch) enterConnection(agent *dispatchedAgent, hello model.AgentConnection) {
	d.agents[agent.key] = agent
	d.disarmRoomless() // at once: the agent may be gone again before anything is assigned
	d.unstrand(agent)
	d.declareHeld(agent.key, agent.generation, hello.Holding)
}

// heldRecord is what a welcome read the agent to hold.
type heldRecord struct {
	running []model.Run
	units   []model.Assignment
}

// welcomeAssignments are what a welcome delivers by its read; before is what the dispatch held for
// the agent when the read began.
func (d *AgentDispatch) welcomeAssignments(
	agent *dispatchedAgent, before map[uuid.UUID]int64, hello model.AgentConnection, read heldRecord, actions helloActions,
) []protocol.Assign {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	agent.greeting = false
	for _, held := range hello.Holding {
		agent.delivered[held.Run] = held.Fence
	}
	// After the hello's names, which may name an older fence, and under the same hold of the mutex:
	// no delivery comes between.
	d.withhold(agent, before, heldBy(read.running, read.units))
	return d.redeliver(agent, hello, read.running, read.units, actions)
}

// heldBefore are the fences of what the dispatch holds for the agent; the caller holds the mutex.
func (d *AgentDispatch) heldBefore(key uuid.UUID) map[uuid.UUID]int64 {
	held := map[uuid.UUID]int64{}
	for id, owned := range d.running {
		if owned.agent == key {
			held[id] = owned.fence
		}
	}
	return held
}

// withhold keeps from the connection what the dispatch held before the welcome's read and the read
// does not show: it ended, and its Withdraw is on its way. The read is the truth for everything
// registered before it (B81). The caller holds the mutex.
func (d *AgentDispatch) withhold(agent *dispatchedAgent, before map[uuid.UUID]int64, read []model.Assignment) {
	for id, fence := range before {
		if !slices.ContainsFunc(read, func(shown model.Assignment) bool { return shown.ID == id && shown.Fence >= fence }) {
			agent.delivered[id] = max(agent.delivered[id], fence)
		}
	}
}

// welcomeSent sends the frames kept for the welcome, and from then on a draining agent can be told.
func (d *AgentDispatch) welcomeSent(agent *dispatchedAgent) {
	agent.open()
	d.mutex.Lock()
	agent.welcomed = true
	d.mutex.Unlock()
	d.confirmDrained(agent.key)
}

// redeliver takes the agent's running runs as its own and answers the assignments its welcome
// delivers again: the runs of its session it does not hold, none a hello decision ends (nor does
// a resume deliver those, B85, B86), none the record ended meanwhile. The caller holds the mutex.
func (d *AgentDispatch) redeliver(agent *dispatchedAgent, hello model.AgentConnection, running []model.Run, units []model.Assignment, actions helloActions) []protocol.Assign {
	assignments := []protocol.Assign{}
	assignments = append(assignments, d.redeliverUnits(agent, hello, running, units, actions)...)
	for _, run := range running {
		if run.IsUnits() || !d.registerRun(run, agent.key) {
			continue // a units run's, or ended or moved since the read (its settled, if any, follows)
		}
		if actions.excluded[run.ID] {
			agent.delivered[run.ID] = run.Fence()
		}
		if run.TakenBy(hello.Session) && !agent.delivered.has(run.ID, run.Fence()) {
			assignments = append(assignments, d.assignFrame(run, 0, d.copySizeLocked(run.ID)))
			agent.delivered[run.ID] = run.Fence()
		}
	}
	return assignments
}

// beginRead counts a read of the record the dispatch takes up later, or a write it registers
// later, until the returned end: meanwhile every end is marked in endedMeanwhile and every
// registration in takenMeanwhile. A mark goes once no read is open that began before it, so under
// writes that always overlap the marks are those of the oldest one's time, which its attempt's
// bound keeps short.
func (d *AgentDispatch) beginRead() (end func()) {
	d.mutex.Lock()
	d.reading++
	d.reads++
	began := d.reads
	if d.open == nil {
		d.open = map[uint64]bool{}
	}
	d.open[began] = true
	d.mutex.Unlock()
	return func() {
		d.mutex.Lock()
		defer d.mutex.Unlock()
		delete(d.open, began)
		if d.reading--; d.reading == 0 {
			clear(d.endedMeanwhile)
			clear(d.takenMeanwhile)
			clear(d.markedAt)
			clear(d.takenAt)
			return
		}
		d.forgetMarks()
	}
}

// forgetMarks drops the marks made before every open read began; the caller holds the mutex.
func (d *AgentDispatch) forgetMarks() {
	if len(d.open) == 0 {
		return
	}
	oldest := slices.Min(slices.Collect(maps.Keys(d.open)))
	for id, at := range d.markedAt {
		if at < oldest {
			delete(d.endedMeanwhile, id)
			delete(d.markedAt, id)
		}
	}
	for id, at := range d.takenAt {
		if at < oldest {
			delete(d.takenMeanwhile, id)
			delete(d.takenAt, id)
		}
	}
}

// endMark is what a mark says of an id: the newest fence the record shows ended, noEnd for none,
// endedForGood for every one. A fence an agent names is never one: it comes from a row of the
// record (endOfRun, endOfAssignment), or is endedForGood where the record shows the run ended.
type endMark int64

const (
	noEnd        endMark = 0
	endedForGood endMark = math.MaxInt64
)

// endOfRun is what a run's row shows ended: all of an ended run, the fences below a held
// assignment's, and nothing of one that no agent was given yet.
func endOfRun(run model.Run) endMark {
	switch {
	case run.State.Ended():
		return endedForGood
	case run.State == model.RunStateRunning && run.Assignment != nil:
		return endMark(run.Fence() - 1)
	}
	return noEnd
}

// endOfAssignment is what a build's or unit's row shows ended: its fence once it is not held, else
// those below it.
func endOfAssignment(assignment model.Assignment) endMark {
	if assignment.Held() {
		return endMark(assignment.Fence - 1)
	}
	return endMark(assignment.Fence)
}

// markEndedMeanwhile is the one place an end is marked while a read or a write is taken up, so
// neither brings back what ended (B81, B83): end and older fences are refused, a later one is not.
// A mark is only raised. It lives as long as a read that began before it. The caller holds the
// mutex.
func (d *AgentDispatch) markEndedMeanwhile(id uuid.UUID, end endMark) {
	if d.reading == 0 || end <= noEnd {
		return
	}
	d.endedMeanwhile[id] = max(d.endedMeanwhile[id], int64(end))
	if d.markedAt == nil {
		d.markedAt = map[uuid.UUID]uint64{}
	}
	d.markedAt[id] = d.reads
}

// learntEnd is markEndedMeanwhile for a caller without the mutex.
func (d *AgentDispatch) learntEnd(id uuid.UUID, end endMark) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.markEndedMeanwhile(id, end)
}

// markAsRecorded marks what the record shows of id once a write about it was refused: a refusal
// alone says nothing, another agent's report is refused too. A read that fails is tried again; the
// server's stop leaves no mark.
func (d *AgentDispatch) markAsRecorded(ctx context.Context, id uuid.UUID) {
	_, _ = retry(ctx, func() error {
		reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
		defer cancel()
		_, end, err := d.readEnd(reading, id)
		if errors.Is(err, model.ErrNotFound) {
			return nil // the record knows nothing of it: nothing to mark
		}
		if err == nil {
			d.learntEnd(id, end)
		}
		return err
	}, finalError)
}

// awaitAssignments waits until no assignment of the agent is being written, at most
// agentWelcomeWait.
func (d *AgentDispatch) awaitAssignments(ctx context.Context, key uuid.UUID) error {
	bound := time.NewTimer(agentWelcomeWait)
	defer bound.Stop()
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for d.inflight[key] > 0 {
		drained := d.drained
		d.mutex.Unlock()
		select {
		case <-drained:
		case <-bound.C:
			d.mutex.Lock()
			return errAssignmentsInFlight
		case <-ctx.Done():
			d.mutex.Lock()
			return ctx.Err()
		}
		d.mutex.Lock()
	}
	return nil
}

// settledOfHeld answers `settled` for each assignment the agent holds or abandoned that is none of
// the assignments the record shows it to hold with that fence (B86), with the record's state: one
// that ended (its `settled` was lost), runs under another agent or fence, went back to queued, or
// is unknown. The last three are also reported (agent.unknown_run): a database that lost a commit
// shows.
func (d *AgentDispatch) settledOfHeld(
	ctx context.Context, key uuid.UUID, holding []model.HeldRun, assigned []model.Assignment,
) ([]protocol.Settled, map[uuid.UUID]*model.Run, error) {
	settled, records := []protocol.Settled{}, map[uuid.UUID]*model.Run{}
	for _, held := range holding {
		if slices.ContainsFunc(assigned, func(assignment model.Assignment) bool {
			return assignment.ID == held.Run && assignment.Fence == held.Fence
		}) {
			continue
		}
		run, end, err := d.readEnd(ctx, held.Run)
		if err == nil {
			d.learntEnd(held.Run, end) // what the record shows, whatever fence the agent named
		}
		switch {
		case errors.Is(err, model.ErrNotFound):
			d.unknownRun(key, held, "the record has no such run")
			settled = append(settled, protocol.Settled{Type: protocol.TypeSettled, Assignment: held.Run, Fence: held.Fence})
			continue
		case err != nil:
			return nil, nil, err
		}
		records[held.Run] = run
		frame := protocol.Settled{
			Type: protocol.TypeSettled, Assignment: run.ID, Fence: held.Fence, State: string(run.State), Promote: d.promotes(ctx, *run, key, held.Fence),
		}
		settled = append(settled, frame)
		if !run.State.Ended() { // an ended one only lost its settled, or the grace gave it away
			d.unknownRun(key, held, "the record shows it "+string(run.State)+", not as this agent's assignment of this fence")
		}
	}
	return settled, records, nil
}

// unknownRun reports a run an agent holds that the record does not show as its running assignment
// (B86): a lost settled, or a database that lost a commit, shows.
func (d *AgentDispatch) unknownRun(key uuid.UUID, held model.HeldRun, why string) {
	we := wideevent.Begin(d.emitter, "agent.unknown_run")
	we.UUID("agent.key", key).UUID("run.id", held.Run).Int64("run.fence", held.Fence).String("run.unknown_reason", why).Success()
	we.Emit()
}

// settledOf is the `settled` of a report of the agent under fence about run, if the record has
// moved past that assignment: the run ended, or it runs under another agent or fence.
func settledOf(run model.Run, key uuid.UUID, fence int64) (protocol.Settled, bool) {
	ours := run.State == model.RunStateRunning && run.AgentID != nil && *run.AgentID == key && run.Fence() == fence
	if ours || (!run.State.Ended() && run.Fence() <= fence) {
		return protocol.Settled{}, false
	}
	return protocol.Settled{Type: protocol.TypeSettled, Assignment: run.ID, Fence: fence, State: string(run.State)}, true
}

// Disconnected implements AgentObserver: the agent's slots go with its connection; its runs stay
// its own (B85); its verdicts not written yet come again after its reconnect (B86).
func (d *AgentDispatch) Disconnected(key uuid.UUID, generation int64) {
	defer d.assign() // once unlocked: a run that waited for this agent's image now waits bounded
	d.mutex.Lock()
	defer d.mutex.Unlock()
	// B85: the grace runs from the end of the current connection; a connection whose welcome
	// failed has no entry, and nothing newer replaced it.
	if agent, found := d.agents[key]; !found || agent.generation == generation {
		delete(d.agents, key)
		d.forgetTurnedAway(key)
		d.armGrace(key)
	}
	for registered, verdict := range d.verdicts {
		if verdict.key == key && verdict.generation == generation {
			d.dropVerdict(registered)
		}
	}
	d.dropResults(key, generation)
	d.forgetSettlements(key, generation) // the next hello enters them anew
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
	case protocol.TypeUnitResults:
		var results protocol.UnitResults
		if err := protocol.Decode(frame, &results); err != nil {
			return err
		}
		return d.resultsArrived(key, generation, results)
	case protocol.TypeFinished:
		var finished protocol.Finished
		if err := protocol.Decode(frame, &finished); err != nil {
			return err
		}
		results, err := d.resultsMatch(key, generation, finished)
		if err != nil {
			return err
		}
		d.report(key, generation, finished, results)
	case protocol.TypeReleased:
		var released protocol.Released
		if err := protocol.Decode(frame, &released); err != nil {
			return err
		}
		d.released(key, released)
	case protocol.TypeAccepted, protocol.TypeStarted:
		var event protocol.AssignmentEvent
		if err := protocol.Decode(frame, &event); err != nil {
			return err
		}
		d.event(key, event)
	case protocol.TypeStale:
		var stale protocol.Stale
		if err := protocol.Decode(frame, &stale); err != nil {
			return err
		}
		d.stale(key, generation, stale)
	case protocol.TypeLogEnd:
		var end protocol.LogEnd
		if err := protocol.Decode(frame, &end); err != nil {
			return err
		}
		d.endLog(key, end)
	}
	return nil
}

// releasesQueued bounds the released frames waiting for their write: one per slot of many agents.
const releasesQueued = 1024

// agentReleased is an agent's released frame, by the agent's key.
type agentReleased struct {
	key      uuid.UUID
	released protocol.Released
}

// released queues the sandbox an agent's released names for its assignment (B90) for its write,
// off the socket's reader: a fact of the assignment, best effort, so one beyond the queue's bound
// is dropped and said on a wide event.
func (d *AgentDispatch) released(key uuid.UUID, released protocol.Released) {
	if released.Sandbox == "" {
		return
	}
	select {
	case d.releases <- agentReleased{key: key, released: released}:
	default:
		d.releasedFailed(released, errReleasesFull)
	}
}

// errReleasesFull is a released dropped because the queue of their writes is full.
var errReleasesFull = errors.New("the queue of released frames is full")

// recordReleases writes the queued released frames one at a time until ctx ends: each once,
// guarded by agent and fence, under the leadership's fence (B81) and bounded; a write that fails is
// said on a wide event and not tried again.
func (d *AgentDispatch) recordReleases(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case next := <-d.releases:
			if err := d.recordRelease(ctx, next); err != nil {
				d.releasedFailed(next.released, err)
			}
		}
	}
}

// recordRelease is the write of one released.
func (d *AgentDispatch) recordRelease(ctx context.Context, next agentReleased) error {
	writing, release := d.hub.fence(ctx)
	defer release()
	attempt, cancel := context.WithTimeout(writing, d.attemptTimeout)
	defer cancel()
	_, err := d.recordSandbox(attempt, next.released.Assignment, next.key, next.released.Fence, next.released.Sandbox)
	return err
}

// releasedFailed says on a wide event that a released's sandbox was not written.
func (d *AgentDispatch) releasedFailed(released protocol.Released, err error) {
	we := wideevent.Begin(d.emitter, "agent.released")
	we.UUID("assignment.id", released.Assignment).Int64("assignment.fence", released.Fence).Bool("degraded", true).Failure(err)
	we.Emit()
}

// counted takes an agent's count of its slots (B84) and assigns what it frees.
func (d *AgentDispatch) counted(key uuid.UUID, generation int64, capacity protocol.CapacityReport) {
	d.mutex.Lock()
	agent, found := d.agents[key]
	if found && agent.generation == generation {
		agent.runs, agent.free, agent.seenSeq = capacity.Runs, capacity.Free, max(agent.seenSeq, capacity.SeenSeq)
		if agent.noRoom && !capacity.NoRoom { // unlike a drain it goes back
			agent.roomSince = time.Now()
		}
		agent.noRoom = capacity.NoRoom
		if agent.noRoom {
			agent.free = 0 // whatever a report says beside it
		}
		if agent.draining = agent.draining || capacity.Draining; agent.draining {
			agent.runs, agent.free = 0, 0 // whatever a report says, before the record says so
		}
		d.disarmRoomless() // by all the report says: one that drains keeps no run waiting
		agent.assigned = slices.DeleteFunc(agent.assigned, func(seq int64) bool { return seq <= agent.seenSeq })
	}
	d.mutex.Unlock()
	d.assign()
	d.confirmDrained(key)
}
