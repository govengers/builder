package service

import (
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
// waits for its log, and with standbys every `settled` (B162); a stopped one sends none. Nobody
// else waits for this: the caller has its verdict.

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

// forgetUndue drops the pair's entry where no `settled` follows its report: the record shows the
// pair as another's. One that is due stays.
func (d *AgentDispatch) forgetUndue(pair settlePair) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if entry := d.settles[pair]; entry != nil && entry.due == nil {
		d.forgetSettlement(pair)
	}
}

// disarm stops the entry's bound.
func (entry *settlement) disarm() {
	if entry.stop != nil {
		entry.stop()
		entry.stop = nil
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

// tell sends `settled`, which lets the agent forget what it holds of the assignment: with standbys
// only while the leadership stayed confirmed from before the record was read (B162), else it is
// decided anew once a resume was confirmed. pauses is pausesSoFar from before that read. run is
// the record it was decided by: nil, or one that shows the assignment as another agent's or
// fence's, waits for no byte of a log.
func (d *AgentDispatch) tell(agent *dispatchedAgent, pauses int, frame protocol.Settled, run *model.Run) {
	d.mutex.Lock()
	if d.keepOvertaken(agent, pauses, frame) {
		d.mutex.Unlock()
		return
	}
	send := d.due(agent, frame, run) // under the same hold: no pause comes between
	d.mutex.Unlock()
	send()
}

// setAsideSettlements keeps of every due `settled` only which pair it is, over a pause with
// standbys: it is decided anew from the record, its wait for the log too, after a confirmed resume
// (B162). The caller holds the mutex.
func (d *AgentDispatch) setAsideSettlements() {
	if !d.hub.standbys {
		return
	}
	for pair, entry := range d.settles {
		if entry.due == nil {
			continue
		}
		entry.due, entry.run, entry.waiting = nil, nil, false
		entry.disarm()
		if agent := d.agents[pair.agent]; agent != nil && agent.generation == entry.connection {
			d.keepUntold(untold{agent: agent, assignment: pair.assignment, fence: pair.fence})
		}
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
			return d.sender(agent, frame, run)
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
// sends none, and one with standbys none while it is paused (B162). The caller holds the mutex.
func (d *AgentDispatch) holdsEverySettled() bool {
	return d.stopped || d.paused && d.hub.standbys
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
	d.forgetSettlement(pair)
	return d.sender(agent, *entry.due, entry.run)
}

// sender sends the frame, asking right before whether it promotes: a key revoked while it waited
// promotes nothing (B94). A pause that began during that question leaves the frame unsaid, to be
// decided anew (B162). The caller holds the mutex.
func (d *AgentDispatch) sender(agent *dispatchedAgent, frame protocol.Settled, run *model.Run) (send func()) {
	ctx, pauses := d.ctx, d.pauses
	return func() {
		if run != nil {
			frame.Promote = d.promotes(ctx, *run, agent.key, frame.Fence)
			d.mutex.Lock()
			overtaken := d.keepOvertaken(agent, pauses, frame)
			d.mutex.Unlock()
			if overtaken {
				return
			}
		}
		agent.send(frame)
	}
}

// keepOvertaken keeps the pair of a `settled` whose read or question, begun at pauses, does not
// count (B162), and says whether it does not. The caller holds the mutex.
func (d *AgentDispatch) keepOvertaken(agent *dispatchedAgent, pauses int, frame protocol.Settled) bool {
	if !d.overtaken(pauses) {
		return false
	}
	d.keepUntold(untold{agent: agent, assignment: frame.Assignment, fence: frame.Fence})
	if !d.paused { // the resume that would have decided it is over
		go d.decideUntold()
	}
	return true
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
