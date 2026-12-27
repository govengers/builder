package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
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
	scope      model.AgentScope // what the connection takes (B158, B175)
	partFiles  bool             // the hello's (B168)
	connection AgentConnection
	runs       int
	// draining is an agent that takes no assignment any more (B153); confirmed that `drained` went
	// to this connection, confirming that the record is being read for it; writes counts the ended
	// writes of the agent's assignments.
	draining, confirmed, confirming bool
	// noRoom is an agent that offers no slot for lack of free space (B172): it takes no new work
	// while it says so, and what it holds goes on.
	noRoom bool
	// unprepared says why the agent holds its slots back after sandboxes it could not prepare,
	// empty while it does not: it counts none free then, or one to try with.
	unprepared string
	// roomSince is when it last had room again: its pulls stood still until then.
	roomSince time.Time
	writes    int
	// free and seenSeq are the agent's last count; assigned the sequences sent since, pending the
	// assignments being written: its free slots are free less the assigned above seenSeq, less the
	// pending. delivered are the runs this connection has: assigned on it, in its welcome, or held.
	free     int
	seenSeq  int64
	seq      int64
	assigned []int64
	pending  int
	// withheld are the assignments held back until the run's files are proven (B166): the
	// record counts them as the agent's, so they take its slots.
	withheld  map[uuid.UUID]bool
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
	return a.free - unseen - a.pending - len(a.withheld)
}

// busySlots are the agent's slots that are not free; the caller holds the mutex.
func (a *dispatchedAgent) busySlots() int { return a.runs - a.freeSlots() }

// settledFrame is the `settled` of a run's assignment of one fence.
func settledFrame(run uuid.UUID, fence int64, state model.RunState, promote bool) protocol.Settled {
	return protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: fence, State: string(state), Promote: promote}
}

// rejoin forgets every agent's connection, with what a pause left in memory about ends: the
// verdicts not written and the ends marked. A failover may have lost what they rest on, and an
// agent still connected would never say its part again (B162). The caller holds the mutex and then
// closes the connections.
func (d *AgentDispatch) rejoin() {
	for key, agent := range d.agents {
		d.leave(key, agent.generation)
	}
	d.forgetEndMarks()
}

// forgetEndMarks drops, with standbys, the ends marked: a failover may have taken back what they
// rest on (B162). The caller holds the mutex.
func (d *AgentDispatch) forgetEndMarks() {
	if d.standbys() {
		clear(d.endedMeanwhile)
		clear(d.markedAt)
	}
}

// unconfirmedSince is overtaken for a caller that does not hold the mutex.
func (d *AgentDispatch) unconfirmedSince(period uint64) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.overtaken(period)
}

// overtaken says whether what was read since period does not count (B162): with standbys the
// leadership is not confirmed now, or a pause began since. What such a read showed may rest on a
// commit that was not acknowledged, so nothing is told an agent and nothing it told the leader is
// forgotten on its word. The caller holds the mutex.
func (d *AgentDispatch) overtaken(period uint64) bool {
	return d.unled() || d.standbys() && d.period != period
}

// unled says whether a dispatch with standbys does not lead now; the caller holds the mutex.
func (d *AgentDispatch) unled() bool { return d.standbys() && (d.paused || d.withdrawn()) }

// standbys says whether other servers stand by to take over (B160).
func (d *AgentDispatch) standbys() bool { return d.hub != nil && d.hub.standbys }

// confirmRead is what comes between a read, begun at period, and what an agent is told on it
// (design B162): with standbys the leadership is committed anew, which is acknowledged only once
// everything committed before it is on the second instance, so what the read showed is. Of an
// overtaken period nothing is committed: errOvertaken, and what was read is to be dropped. It waits
// for that instance: the caller holds no mutex and is not the change feed.
func (d *AgentDispatch) confirmRead(ctx context.Context, period uint64) error {
	switch {
	case !d.standbys():
		return nil
	case d.unconfirmedSince(period):
		return errOvertaken
	}
	// Those who ask at once share one commit: one that began after they asked (sharedlook).
	d.sharing.Do(func() { d.confirmations.Of = d.confirmNow })
	_, err := d.confirmations.Get(ctx)
	return err
}

// confirmNow commits for all who wait for it, on the leading period it begins in: a period's end
// ends their wait.
func (d *AgentDispatch) confirmNow(context.Context) (struct{}, error) {
	d.mutex.Lock()
	ctx := d.leadingContext()
	d.mutex.Unlock()
	if ctx == nil { // before Run
		ctx = context.Background()
	}
	return struct{}{}, d.hub.confirm(ctx)
}

// tellRead is tell for what a mere read showed: it goes only once the read is confirmed. One that
// cannot be tells nothing, and the agent's connection is closed for it to ask anew.
func (d *AgentDispatch) tellRead(ctx context.Context, agent *dispatchedAgent, period uint64, frame protocol.Settled, run *model.Run) {
	if err := d.confirmRead(ctx, period); err != nil {
		d.unconfirmed(agent, period, frame, err)
		return
	}
	d.tell(agent, period, frame, run)
}

// unconfirmed closes the agent's connection for a `settled` that could not be confirmed with err:
// it asks anew.
func (d *AgentDispatch) unconfirmed(agent *dispatchedAgent, period uint64, frame protocol.Settled, err error) {
	if d.unconfirmedSince(period) { // errOvertaken, or a pause took the confirmation's place
		d.mutex.Lock()
		defer d.mutex.Unlock()
		d.rejoinOvertaken(agent.key)
		return
	}
	we := wideevent.Begin(d.emitter, "agent.settled_unconfirmed") // the feed's and a retry's have no event
	we.UUID("agent.key", agent.key).UUID("run.id", frame.Assignment).Int64("run.fence", frame.Fence).Failure(err)
	we.Emit()
	d.hub.rejoinOne(agent.key)
}

// withdrawn says, with standbys, that the leadership withdrew its admission, which it does before
// the caller of a commit of unknown outcome has its error: the dispatch hears of the pause only
// later (B162).
func (d *AgentDispatch) withdrawn() bool {
	return d.standbys() && !d.hub.admitted()
}

func (d *AgentDispatch) periodSoFar() uint64 {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.period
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
	period := d.periodSoFar()
	if err := d.promiseGrace(ctx); err != nil { // before a welcome tells a fence of it
		return AgentWelcome{}, err
	}
	if err := d.awaitAssignments(ctx, key); err != nil {
		return AgentWelcome{}, err
	}
	agent := &dispatchedAgent{
		key: key, generation: generation, session: hello.Session, scope: hello.Scope, partFiles: hello.PartFiles, connection: connection, runs: hello.Capacity, draining: hello.Draining, noRoom: hello.NoRoom, unprepared: hello.Unprepared, delivered: deliveries{},
		greeting: true,
	}
	d.mutex.Lock()
	d.enterConnection(agent, hello)
	before := d.heldBefore(key)
	d.mutex.Unlock()
	read, actions, err := d.readHeld(ctx, key, hello)
	if err != nil {
		return AgentWelcome{}, err
	}
	read.period = period
	if err := d.confirmRead(ctx, period); err != nil { // what the welcome tells rests on that read
		return AgentWelcome{}, fmt.Errorf("%w: %w", errNotConfirmed, err)
	}
	welcome, taken := d.decideWelcome(agent, before, hello, read, actions)
	if !taken { // a welcome names what the agent may forget: the agent dials again once the server leads
		return AgentWelcome{}, errNotConfirmed
	}
	welcome.Sent = func() { d.welcomeSent(agent) }
	d.act(key, generation, actions)
	d.deliverLacking() // what was registered after the welcome's read follows the welcome
	return welcome, nil
}

// readHeld reads what a welcome answers its hello with: what the record shows the agent to hold,
// what it is told to forget, the records of those, and what follows from the hello beside it. The
// period of the read is the caller's to set.
func (d *AgentDispatch) readHeld(
	ctx context.Context, key uuid.UUID, hello model.AgentConnection,
) (read heldRecord, actions helloActions, err error) {
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	if read.running, err = d.runningOf(reading, key); err != nil {
		return read, actions, err
	}
	if read.units, err = d.heldUnitsOf(reading, key); err != nil {
		return read, actions, err
	}
	held := heldBy(read.running, read.units)
	actions = reconcileHello(hello, held)
	names := d.projectsOfRuns(read.running)
	if hello.Scope.KeyProjects() != nil {
		if err = d.nameHeldRuns(reading, held, names); err != nil {
			return read, actions, err
		}
	}
	refuseByKey(hello.Scope, names, held, &actions)
	refuseForeign(hello.Scope, names, held, &actions)
	read.forgotten, read.records, err = d.settledOfHeld(reading, hello.Scope, key, append(slices.Clone(hello.Holding), hello.Abandoned...), held)
	return read, actions, err
}

// nameHeldRuns completes names with the run of every held assignment the dispatch does not know,
// from the record, so that a key bound to projects fails closed (B175). A run it cannot read
// leaves the hello unanswered: nothing is delivered and nothing given up on a guess. A run the
// record does not have is of no project the key allows.
func (d *AgentDispatch) nameHeldRuns(ctx context.Context, held []model.Assignment, names map[uuid.UUID]string) error {
	for _, assignment := range held {
		if _, known := names[assignment.Run]; known {
			continue
		}
		run, err := d.readRun(ctx, assignment.Run)
		switch {
		case errors.Is(err, model.ErrNotFound):
		case err != nil:
			return fmt.Errorf("%w: read the run of the held assignment %s: %w", errNotConfirmed, assignment.ID, err)
		default:
			names[assignment.Run] = run.Project
		}
	}
	return nil
}

// decideWelcome decides all a welcome tells under one hold of the mutex, so that no pause and no
// other connection of the agent comes between: what it delivers, and the `settled` frames that go
// with it. It takes nothing, and says so, of a read a pause overtook (B162), or once the connection
// is no longer its agent's.
func (d *AgentDispatch) decideWelcome(
	agent *dispatchedAgent, before map[uuid.UUID]int64, hello model.AgentConnection, read heldRecord, actions helloActions,
) (welcome AgentWelcome, taken bool) {
	var asks []func()
	defer func() { // once unlocked
		for _, ask := range asks {
			ask()
		}
	}()
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.overtaken(read.period) || d.agents[agent.key] != agent {
		return welcome, false
	}
	// in this order: welcomeSettled takes out of read.forgotten what waits for its log
	welcome.Assignments = d.welcomeAssignments(agent, before, hello, read, actions)
	welcome.Resends = d.askLackingLocked(agent, hello.Holding, read.records) // a settled waits for what it asks
	welcome.Settled, asks = d.welcomeSettled(agent, read.forgotten, read.records, hello.Abandoned)
	return welcome, true
}

// welcomeSettled answers the welcome's `settled` frames that go with it, and what asks for the logs
// of the others, which follow once those are here; an abandoned pair's log is gone. The caller
// holds the mutex, and asks once it does not.
func (d *AgentDispatch) welcomeSettled(
	agent *dispatchedAgent, settled []protocol.Settled, records map[uuid.UUID]*model.Run, abandoned []model.HeldRun,
) (left []protocol.Settled, asks []func()) {
	left = slices.DeleteFunc(settled, func(frame protocol.Settled) bool {
		pair := settlePair{agent: agent.key, assignment: frame.Assignment, fence: frame.Fence}
		entry, run := d.settles[pair], records[frame.Assignment]
		gone := slices.ContainsFunc(abandoned, func(one model.HeldRun) bool { return one.Run == frame.Assignment && one.Fence == frame.Fence })
		if entry != nil && entry.connection == agent.generation && entry.outcome && !gone && run != nil && !anothers(*run, agent.key, frame.Fence) {
			entry.generation = logGeneration(run, frame.Fence)
			if d.lacks(pair, entry) || d.uncopied(pair, entry) {
				asks = append(asks, d.due(agent, frame, run))
				return true
			}
		}
		d.forgetSettlement(pair)
		return false
	})
	return left, asks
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
	// forgotten are the pairs the welcome tells the agent to forget; records, their runs' rows.
	forgotten []protocol.Settled
	records   map[uuid.UUID]*model.Run
	// period is periodSoFar from before the read.
	period uint64
}

// welcomeAssignments are what a welcome delivers by its read; before is what the dispatch held for
// the agent when the read began. The caller holds the mutex.
func (d *AgentDispatch) welcomeAssignments(
	agent *dispatchedAgent, before map[uuid.UUID]int64, hello model.AgentConnection, read heldRecord, actions helloActions,
) []protocol.Assign {
	agent.greeting = false
	// A pair the welcome tells it to forget is none it holds: it is not marked as delivered.
	for _, held := range hello.Holding {
		if !slices.ContainsFunc(read.forgotten, func(told protocol.Settled) bool { return told.Assignment == held.Run && told.Fence == held.Fence }) {
			agent.delivered[held.Run] = held.Fence
		}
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
	withheld := len(agent.withheld) > 0
	d.mutex.Unlock()
	if withheld {
		d.assign() // the catch-up may have woken the dispatch while the welcome was made
	}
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
		if run.TakenBy(hello.Session) && !agent.delivered.has(run.ID, run.Fence()) && !d.heldBack(agent, run.ID, run) {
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
// assignment's, every fence up to the one of a run queued off its agent (model.Run.MoveOff), and
// nothing of one that no agent was given yet.
func endOfRun(run model.Run) endMark {
	switch {
	case run.State.Ended():
		return endedForGood
	case run.State == model.RunStateRunning && run.Assignment != nil:
		return endMark(run.Fence() - 1)
	case run.State == model.RunStateQueued:
		return endMark(run.Fence()) // 0, which is noEnd, without an assignment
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

// learntRead is learntEnd for what a read begun in period showed, if that still counts.
func (d *AgentDispatch) learntRead(period uint64, id uuid.UUID, end endMark) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if !d.overtaken(period) {
		d.markEndedMeanwhile(id, end)
	}
}

// markAsRecorded marks what the record shows of id once a write about it was refused: a refusal
// alone says nothing, another agent's report is refused too. A read that fails is tried again; the
// server's stop leaves no mark.
func (d *AgentDispatch) markAsRecorded(ctx context.Context, id uuid.UUID) {
	_, _ = retry(ctx, func() error {
		reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
		defer cancel()
		period := d.periodSoFar()
		_, end, err := d.readEnd(reading, id)
		if errors.Is(err, model.ErrNotFound) {
			return nil // the record knows nothing of it: nothing to mark
		}
		if err == nil {
			d.learntRead(period, id, end)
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
// shows. records are the rows that say so.
func (d *AgentDispatch) settledOfHeld(
	ctx context.Context, scope model.AgentScope, key uuid.UUID, holding []model.HeldRun, assigned []model.Assignment,
) ([]protocol.Settled, map[uuid.UUID]*model.Run, error) {
	settled, records := []protocol.Settled{}, map[uuid.UUID]*model.Run{}
	for _, held := range holding {
		if slices.ContainsFunc(assigned, func(assignment model.Assignment) bool {
			return assignment.ID == held.Run && assignment.Fence == held.Fence
		}) {
			continue
		}
		period := d.periodSoFar()
		run, end, err := d.readEnd(ctx, held.Run)
		if err == nil {
			d.learntRead(period, held.Run, end) // what the record shows, whatever fence the agent named
		}
		switch {
		case errors.Is(err, model.ErrNotFound):
			d.unknownRun(key, held, "the record has no such run")
			settled = append(settled, protocol.Settled{Type: protocol.TypeSettled, Assignment: held.Run, Fence: held.Fence})
			continue
		case err != nil:
			return nil, nil, err
		}
		switch shown, err := d.shownHeld(ctx, *run, key, held); {
		case err != nil:
			return nil, nil, err
		case shown:
			continue // whatever the list of what the agent holds left out
		}
		records[held.Run] = run
		frame := protocol.Settled{
			Type: protocol.TypeSettled, Assignment: run.ID, Fence: held.Fence, State: string(run.State), Promote: d.promotes(ctx, *run, key, held.Fence),
		}
		settled = append(settled, withinKey(scope, *run, frame))
		if !run.State.Ended() { // an ended one only lost its settled, or the grace gave it away
			d.unknownRun(key, held, "the record shows it "+string(run.State)+", not as this agent's assignment of this fence")
		}
	}
	return settled, records, nil
}

// shownHeld says whether the row of held, read as run, shows the agent holding it under that fence:
// a command's run names its agent, a build's or unit's assignment is read.
func (d *AgentDispatch) shownHeld(ctx context.Context, run model.Run, key uuid.UUID, held model.HeldRun) (bool, error) {
	switch {
	case run.State != model.RunStateRunning:
		return false, nil
	case run.AgentID != nil:
		return *run.AgentID == key && run.Fence() == held.Fence, nil
	case d.readAssignment == nil:
		return false, nil
	}
	assignment, err := d.readAssignment(ctx, held.Run)
	if errors.Is(err, model.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return assignment.IsOf(key, held.Fence), nil
}

// askLackingLocked answers the `resend` of every held log this server has less of than the agent (B89):
// a server that took over has what the former leader copied, or nothing. records are the rows of
// what the agent no longer holds by the record (takeEndedLocked). The caller holds the mutex.
func (d *AgentDispatch) askLackingLocked(agent *dispatchedAgent, holding []model.HeldRun, records map[uuid.UUID]*model.Run) []protocol.Resend {
	key, resends := agent.key, []protocol.Resend{}
	for _, held := range holding {
		id, run := held.Run, records[held.Run]
		var generation int64
		switch {
		case run == nil: // running, as the welcome delivered or found it
			if owner, owned := d.running[id]; !owned || owner.agent != key || owner.fence != held.Fence {
				continue
			}
			generation = d.generationOf(id, held.Fence)
		case run.State.Ended() && run.Assignment != nil && !anothers(*run, key, held.Fence):
			generation = logGeneration(run, held.Fence)
		default:
			continue
		}
		size := d.logSizeLocked(id, generation)
		if size >= min(held.LogBytes, d.logs.CopyBound()) {
			continue
		}
		if run != nil {
			d.takeEndedLocked(key, held, *run, generation)
		}
		if current := d.copies[id]; current != nil {
			current.asked, current.askedOf, current.askedAt = size, agent.generation, time.Now()
		}
		resends = append(resends, protocol.Resend{Type: protocol.TypeResend, Assignment: id, Offset: size})
	}
	return resends
}

// takeEndedLocked takes up again the copy of an ended run's log the agent holds, for
// logCompletion, so that its bytes are taken. Long after the run's end nobody waits for them,
// unless the log's claim still stands, which its own timer alone ends. The caller holds the mutex.
func (d *AgentDispatch) takeEndedLocked(key uuid.UUID, held model.HeldRun, run model.Run, generation int64) {
	claim := logClaimKey{held.Run, held.Fence}
	_, claimed := d.claims[claim]
	ended := endedAt(run)
	late := d.mender != nil && !claimed && d.claimLeft(&ended) <= 0
	d.endLogIn(held.Run, dispatched{agent: key, fence: held.Fence}, generation, logCompletion)
	if late {
		d.quietLocked(claim)
	}
	// the length of a pair with an outcome is final: its copy ends once it has it
	if current := d.copies[held.Run]; current != nil && current.length == nil && (held.Verdict != nil || held.ResultsFollow) {
		current.length = new(min(held.LogBytes, d.logs.CopyBound()))
	}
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
	d.leave(key, generation)
}

// leave forgets the agent's connection of generation; the caller holds the mutex.
func (d *AgentDispatch) leave(key uuid.UUID, generation int64) {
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
		lacked := agent.lacksRoom()
		agent.runs, agent.free, agent.seenSeq = capacity.Runs, capacity.Free, max(agent.seenSeq, capacity.SeenSeq)
		agent.noRoom, agent.unprepared = capacity.NoRoom, capacity.Unprepared
		if agent.noRoom {
			agent.free = 0 // whatever a report says beside it
		}
		if agent.draining = agent.draining || capacity.Draining; agent.draining {
			agent.runs, agent.free = 0, 0 // whatever a report says, before the record says so
		}
		if lacked && !agent.lacksRoom() { // unlike a drain it goes back
			agent.roomSince = time.Now()
		}
		d.disarmRoomless() // by all the report says: one that drains keeps no run waiting
		agent.assigned = slices.DeleteFunc(agent.assigned, func(seq int64) bool { return seq <= agent.seenSeq })
	}
	d.mutex.Unlock()
	d.assign()
	d.confirmDrained(key)
}
