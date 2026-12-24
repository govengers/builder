package service

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// An agent deletes its log at `settled`, so every `settled` after a welcome's goes out here, and
// the welcome's are decided here too (design B163). That of a pair whose agent reported an outcome
// waits until this server has the log, as long as the agent named it or as long as its logEnd says
// it is, or until the connected agent sent no further byte of it for logCompletion: one that can no
// longer open its log gets it all the same. A pair without an outcome, one the record shows as
// another agent's or fence's, and an abandoned one wait for no byte. A paused server holds what
// waits for its log, and with standbys every `settled`, until its resume closes the connections
// (B162); a stopped one sends none. Nobody
// else waits for this: the caller has its verdict.
//
// With standbys the `settled` of an outcome whose log is here waits, copyWait at most, until one
// of them has the log on its disk (B166): this server's disk may die with it. After that wait the
// leadership is confirmed anew.

// LogCopies are the standbys' copies of the logs. *replica.Feed satisfies it.
type LogCopies interface {
	// AwaitCopy calls done once, on a goroutine of its own, as soon as a standby has size bytes of
	// the log at path on its disk, or none could; ctx ends the wait without it.
	AwaitCopy(ctx context.Context, path string, size int64, done func())
}

// copyWait bounds the wait of a `settled` for a standby's copy of its log.
const copyWait = 5 * time.Second

// settlePair is an agent's assignment of one fence, as its `settled` names it.
type settlePair struct {
	agent, assignment uuid.UUID
	fence             int64
}

// settlement is what the dispatch knows of a pair's `settled`. decide alone reads it.
type settlement struct {
	// connection is the agent's connection it belongs to: it goes with that one, and the next
	// hello enters it anew.
	connection int64
	// outcome says that the agent reported one, and named the length of its log then.
	outcome bool
	named   int64
	// end is the length the agent's logEnd says, -1 before it.
	end int64
	// due is the `settled` to send, nil while none was asked for; run is the record it was asked
	// by, nil where there is none, and says at the send whether it promotes (B94).
	due        *protocol.Settled
	run        *model.Run
	generation int64 // of the log
	// waiting is set from the first decision that the log is missing: size is what was here when
	// it last grew, at grown. stop disarms the bound.
	waiting bool
	size    int64
	grown   time.Time
	stop    func() bool
	// copying is set once a standby was asked for the log, copied once one has it or the wait is
	// over.
	copying, copied, late bool
	forget                context.CancelFunc // the question to the standbys
}

// declareOutcome enters that the agent's connection reported an outcome of the pair, with its
// log's length. The caller holds the mutex.
func (d *AgentDispatch) declareOutcome(pair settlePair, connection, named int64) {
	entry := d.settles[pair]
	if entry != nil && entry.connection > connection {
		return
	}
	if entry == nil || entry.connection != connection {
		d.forgetSettlement(pair)
		entry = d.enter(pair, connection)
	}
	entry.outcome, entry.named = true, max(entry.named, named)
}

// declareHeld enters the outcomes a hello reports, in place of what its agent's former
// connections left. The caller holds the mutex.
func (d *AgentDispatch) declareHeld(agent uuid.UUID, connection int64, holding []model.HeldRun) {
	d.forgetSettlements(agent, connection)
	for _, one := range holding {
		if one.Verdict != nil || one.ResultsFollow {
			d.declareOutcome(settlePair{agent: agent, assignment: one.Run, fence: one.Fence}, connection, one.LogBytes)
		}
	}
}

// enter is a new entry of the pair; the caller holds the mutex.
func (d *AgentDispatch) enter(pair settlePair, connection int64) *settlement {
	if d.settles == nil {
		d.settles = map[settlePair]*settlement{}
	}
	entry := &settlement{connection: connection, end: -1}
	d.settles[pair] = entry
	return entry
}

// forgetSettlement drops the pair's entry; the caller holds the mutex.
func (d *AgentDispatch) forgetSettlement(pair settlePair) {
	if entry := d.settles[pair]; entry != nil {
		entry.disarm()
		delete(d.settles, pair)
	}
}

// forgetUndue drops the entry the report of the agent's connection left, where no `settled` follows
// it: the record shows the pair as another's. One that is due stays, and a newer connection's.
func (d *AgentDispatch) forgetUndue(pair settlePair, connection int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if entry := d.settles[pair]; entry != nil && entry.connection == connection && entry.due == nil {
		d.forgetSettlement(pair)
	}
}

// disarm stops the entry's bound.
func (entry *settlement) disarm() {
	if entry.stop != nil {
		entry.stop()
		entry.stop = nil
	}
	if entry.forget != nil {
		entry.forget()
		entry.forget = nil
	}
}

// forgetSettlements drops what belongs to a connection of the agent up to generation; the caller
// holds the mutex.
func (d *AgentDispatch) forgetSettlements(agent uuid.UUID, generation int64) {
	for pair, entry := range d.settles {
		if pair.agent == agent && entry.connection <= generation {
			d.forgetSettlement(pair)
		}
	}
}

// tell sends `settled`, which lets the agent forget what it holds of the assignment and cannot be
// taken back. With standbys it goes only while the leadership stayed confirmed since before the
// read or the write it rests on, period being periodSoFar from then (B162). run is the record it
// was decided by: nil, or one that shows the assignment as another agent's or fence's, waits for no
// byte of a log.
func (d *AgentDispatch) tell(agent *dispatchedAgent, period uint64, frame protocol.Settled, run *model.Run) {
	d.mutex.Lock()
	if d.dropOvertaken(agent, period, frame) {
		d.mutex.Unlock()
		return
	}
	send := d.due(agent, frame, run) // under the same hold: no pause comes between
	d.mutex.Unlock()
	send()
}

// dropOvertaken drops a `settled` whose read or question, begun at period, does not count (B162),
// and says whether it does not. It is not kept: the agent's next welcome answers the pair. The
// pair's entry stays, which may be a newer connection's by now: an entry goes with its connection or
// with its own decision, nowhere else (B163). A paused leader closes the connections at its
// confirmed resume; after that the agent may have had its welcome before this end was written, so
// its connection is closed once more for it to ask anew. The caller holds the mutex.
func (d *AgentDispatch) dropOvertaken(agent *dispatchedAgent, period uint64, frame protocol.Settled) bool {
	if !d.overtaken(period) {
		return false
	}
	d.rejoinOvertaken(agent.key)
	return true
}

// rejoinOvertaken closes the connection of an agent that was not told what a read a pause overtook
// showed, for it to ask anew; while the leader does not lead, its confirmed resume does that. The
// caller holds the mutex.
func (d *AgentDispatch) rejoinOvertaken(key uuid.UUID) {
	if !d.paused && !d.withdrawn() {
		d.hub.rejoinOne(key)
	}
}

// due makes the pair's `settled` due and decides it; the caller holds the mutex.
func (d *AgentDispatch) due(agent *dispatchedAgent, frame protocol.Settled, run *model.Run) (send func()) {
	pair := settlePair{agent: agent.key, assignment: frame.Assignment, fence: frame.Fence}
	entry := d.settles[pair]
	switch {
	case entry != nil && entry.connection > agent.generation:
		return func() {} // that connection's own decision
	case entry == nil || entry.connection != agent.generation:
		d.forgetSettlement(pair)
		if !d.holdsEverySettled() {
			return d.sender(agent, frame, run, false)
		}
		entry = d.enter(pair, agent.generation)
	}
	if run == nil || anothers(*run, agent.key, frame.Fence) {
		entry.outcome = false
	}
	entry.due, entry.run, entry.generation = &frame, run, logGeneration(run, frame.Fence)
	return d.decide(pair)
}

// logGeneration names the log of the record's row: a build's or unit's its fence (B128), 1 a
// command run's.
func logGeneration(run *model.Run, fence int64) int64 {
	if run != nil && run.AgentID == nil && run.Assignment != nil {
		return fence
	}
	return 1
}

// anothers says whether the record shows the run's assignment as another agent's or fence's: one
// that has not ended and has none is no agent's, as a run given back to the queue.
func anothers(run model.Run, agent uuid.UUID, fence int64) bool {
	if run.Assignment == nil {
		return !run.State.Ended()
	}
	return run.Assignment.Agent != agent || run.Assignment.Fence != fence
}

// holdsEverySettled says whether no `settled` may go now, whatever it is of: a stopped server
// sends none, and one with standbys none while it is paused or its admission is withdrawn (B162).
// The caller holds the mutex.
func (d *AgentDispatch) holdsEverySettled() bool {
	return d.stopped || d.unled()
}

// decide is the one place a pair's `settled` is decided, at every event of it: it reads what is
// now, and answers what is to be sent, to be called without the dispatch's lock, which the caller
// holds: neither the record's read nor a socket's write is the dispatch's to wait for.
func (d *AgentDispatch) decide(pair settlePair) (send func()) {
	nothing := func() {}
	entry := d.settles[pair]
	if entry == nil || entry.due == nil {
		return nothing
	}
	agent := d.agents[pair.agent]
	if agent == nil || agent.generation != entry.connection {
		d.forgetSettlement(pair)
		return nothing
	}
	if d.holdsEverySettled() {
		return nothing
	}
	lacks := entry.outcome && d.lacks(pair, entry)
	if d.paused && (lacks || entry.waiting && entry.outcome) { // what waits for its log is held
		return nothing
	}
	if lacks {
		if ask, waits := d.await(pair, entry); waits {
			return ask
		}
	}
	if d.uncopied(pair, entry) {
		return d.awaitCopy(pair, entry)
	}
	d.forgetSettlement(pair)
	send = d.sender(agent, *entry.due, entry.run, entry.late)
	if entry.copied {
		return d.afterWait(agent, *entry.due, send)
	}
	return send
}

// afterWait sends once the leadership is committed anew: the confirmation of the read is older
// than a wait for a copy takes (B162, B166). The caller holds the mutex.
func (d *AgentDispatch) afterWait(agent *dispatchedAgent, frame protocol.Settled, send func()) func() {
	ctx, period := d.leadingContext(), d.period
	return func() {
		if err := d.confirmRead(ctx, period); err != nil {
			d.unconfirmed(agent, period, frame, err)
			return
		}
		d.mutex.Lock()
		overtaken := d.dropOvertaken(agent, period, frame)
		d.mutex.Unlock()
		if !overtaken {
			send()
		}
	}
}

// sender sends the frame, asking right before whether it promotes: a key revoked while it waited
// promotes nothing (B94). That question's answer is not confirmed (B162): a promotion is a
// permission, which an admin is just giving, and nothing the agent forgets or stops. A pause that
// began during that question leaves the frame unsaid (B162). uncopied is a frame that goes without
// a standby's copy of its log, the wait for one over: counted as it goes (B166). The caller holds
// the mutex.
func (d *AgentDispatch) sender(agent *dispatchedAgent, frame protocol.Settled, run *model.Run, uncopied bool) (send func()) {
	ctx, period := d.ctx, d.period
	return func() {
		if run != nil {
			frame.Promote = d.promotes(ctx, *run, agent.key, frame.Fence)
			d.mutex.Lock()
			overtaken := d.dropOvertaken(agent, period, frame)
			d.mutex.Unlock()
			if overtaken {
				return
			}
		}
		if uncopied {
			d.metrics.uncopied.Inc()
		}
		agent.send(frame)
	}
}

// lacks says whether the pair's log is still to come; the caller holds the mutex.
func (d *AgentDispatch) lacks(pair settlePair, entry *settlement) bool {
	end := entry.end
	if current := d.copies[pair.assignment]; current != nil && current.agent == pair.agent && current.fence == pair.fence && current.end >= 0 {
		end = current.end
	}
	need := min(entry.named, d.logs.CopyBound())
	if end >= 0 {
		need = min(need, end)
	}
	return need > 0 && d.logSizeLocked(pair.assignment, entry.generation) < need
}

// await keeps a `settled` whose log is missing for as long as bytes of it come, and says whether
// it still waits. When it begins to, it claims the log's copy and answers what asks the agent for
// the rest. The caller holds the mutex.
func (d *AgentDispatch) await(pair settlePair, entry *settlement) (ask func(), waits bool) {
	ask = func() {}
	size := d.logSizeLocked(pair.assignment, entry.generation)
	if !entry.waiting {
		entry.waiting, entry.size, entry.grown = true, size, time.Now()
		d.endLogIn(pair.assignment, dispatched{agent: pair.agent, fence: pair.fence}, entry.generation, logCompletion)
		current := d.copies[pair.assignment]
		ask = func() { d.askResend(pair.agent, pair.assignment, size, current) }
	}
	if size > entry.size {
		entry.size, entry.grown = size, time.Now()
	}
	left := time.Until(entry.grown.Add(logCompletion))
	if left <= 0 {
		return ask, false
	}
	if entry.stop == nil {
		d.armSettlement(pair, entry, left)
	}
	return ask, true
}

// uncopied says whether the pair's `settled` still waits for a standby's copy of its log; the
// caller holds the mutex.
func (d *AgentDispatch) uncopied(pair settlePair, entry *settlement) bool {
	return d.logCopies != nil && entry.outcome && !entry.copied && d.logSizeLocked(pair.assignment, entry.generation) > 0
}

// awaitCopy asks the standbys for the pair's log, once, and decides the pair again as soon as one
// has it or copyWait passed. It answers what asks them. The caller holds the mutex.
func (d *AgentDispatch) awaitCopy(pair settlePair, entry *settlement) (ask func()) {
	if entry.copying {
		return func() {}
	}
	entry.copying = true
	entry.disarm() // the bound of the wait for its bytes
	// The entry's own: whoever drops it takes the question back.
	ctx, cancel := context.WithCancel(context.Background())
	entry.forget = cancel
	size, path := d.logSizeLocked(pair.assignment, entry.generation), d.logs.PathOf(pair.assignment, entry.generation)
	entry.stop = d.afterFunc(copyWait, func() { d.copyOver(pair, entry, true) })
	return func() { d.logCopies.AwaitCopy(ctx, path, size, func() { d.copyOver(pair, entry, false) }) }
}

// copyOver ends the wait for a standby's copy: one has it, none could, or, late, the bound passed.
func (d *AgentDispatch) copyOver(pair settlePair, entry *settlement, late bool) {
	d.mutex.Lock()
	if d.settles[pair] != entry || entry.copied {
		d.mutex.Unlock()
		return
	}
	entry.copied, entry.late = true, late
	entry.disarm()
	send := d.decide(pair)
	d.mutex.Unlock()
	send()
}

// armSettlement decides the pair again after delay; the caller holds the mutex.
func (d *AgentDispatch) armSettlement(pair settlePair, entry *settlement, delay time.Duration) {
	entry.stop = d.afterFunc(delay, func() {
		d.mutex.Lock()
		if d.settles[pair] != entry {
			d.mutex.Unlock()
			return
		}
		entry.stop = nil
		send := d.decide(pair)
		d.mutex.Unlock()
		send()
	})
}

// resumeSettlements decides every due `settled` anew as a pause ends: the agents have
// logCompletion from now. It answers what is to be sent; the caller holds the mutex.
func (d *AgentDispatch) resumeSettlements() (sends []func()) {
	for pair, entry := range d.settles {
		entry.grown = time.Now()
		sends = append(sends, d.decide(pair))
	}
	return sends
}
