package service

import (
	"cmp"
	"errors"
	"os"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// runCopy is the leader's copy of a run's log from its agent's frames (B89): the agent's file is
// the original, the copy takes a frame only at its end. A run that ended takes the frames of its
// last fence until the agent's logEnd or logCompletion after the end, then the copy closes and
// B72's followers get their end.
type runCopy struct {
	copier *runlog.Copier // nil until the first frame
	agent  uuid.UUID
	fence  int64
	// generation names the log it copies: a build's or unit's fence, 1 for a command run (B128).
	generation int64
	ending     bool
	stop       func() bool // the logCompletion timer of an ended run
	end        int64       // the length of the agent's closed file (logEnd), -1 before
	// length is the recorded length of a log claimed for it, nil otherwise (B163); holds is what
	// the copy has grown to, at grewAt: a frame that adds nothing is no growth.
	length  *int64
	claimed bool // for a log short here: it stays while its bytes arrive
	holds   int64
	grewAt  time.Time
	// asked is the offset the last resend asked for, at askedAt, of the agent's connection
	// askedOf: a gap is asked for once of a connection until the copy moves past it or
	// resendAgain passed, and the next connection is asked anew.
	asked, askedOf int64
	askedAt        time.Time
	// asking says that the claim's one question to the other servers is out, which has its own
	// bound, and overdue that the claim's time ran out meanwhile.
	asking, overdue bool
}

// resendAgain is how long a resend of one offset stands before it is asked again.
const resendAgain = 2 * time.Second

// copySettling is how long after its last byte a copy whose bound passed stays, while its bytes
// arrive (B163).
const copySettling = 5 * time.Second

// logCompletion bounds how long the copy of an ended run waits for the agent's logEnd (B89).
const logCompletion = 60 * time.Second

// ReceivedLog implements AgentObserver: a binary frame of a run's log. A frame of the agent's own
// assignment of the run lands at the copy's end; one after the end asks for the bytes before it
// (`resend`); a frame of another agent or fence is dropped. A frame that does not decode is an
// error: the connection closes with 1007.
func (d *AgentDispatch) ReceivedLog(key uuid.UUID, _ int64, frame []byte) error {
	log, err := protocol.DecodeLog(frame)
	if err != nil {
		return err
	}
	current := d.copierOf(key, log.Assignment, log.Fence)
	if current == nil {
		return nil
	}
	size, err := current.Append(log.Offset, log.Data)
	switch {
	case errors.Is(err, runlog.ErrGap):
		d.askResend(key, log.Assignment, size, current)
	case err != nil && !errors.Is(err, runlog.ErrClosed):
		we := wideevent.Begin(d.emitter, "run.log_copy")
		we.UUID("run.id", log.Assignment).UUID("agent.key", key).Failure(err)
		we.Emit()
	}
	d.copied(log.Assignment, current, size)
	return nil
}

// generationOf is the generation of the log of the run or assignment id at fence: a build's or
// unit's its fence, so each agent that takes it writes its own file, a command run's 1 whatever
// its fence; the caller holds the mutex.
func (d *AgentDispatch) generationOf(id uuid.UUID, fence int64) int64 {
	if _, held := d.units[id]; held {
		return fence
	}
	return 1
}

// claimLog is the run's or assignment's copy, claimed for owner now, before any byte of it comes;
// the caller holds the mutex.
func (d *AgentDispatch) claimLog(id uuid.UUID, owner dispatched, generation int64) *runCopy {
	current := d.copies[id]
	if current == nil {
		current = &runCopy{agent: owner.agent, fence: owner.fence, generation: generation, end: -1, asked: -1}
		d.copies[id] = current
	}
	if current.copier == nil {
		if copier, err := d.logs.Copy(id, current.generation); err == nil {
			current.copier, current.holds = copier, copier.Size() // another writer has the log otherwise: none of this owner
			if state := d.claims[logClaimKey{id, current.fence}]; state == claimOver || state == logWhole {
				copier.Late() // nothing of it is waited for: bytes are taken, nobody waits for them
			}
		}
	}
	return current
}

// copierOf is the copy of the run's log for a frame of the agent's assignment of fence, opened at
// its first frame; nil for a frame of another agent or fence, of a run no agent owns, or of a log
// another writer has.
func (d *AgentDispatch) copierOf(key, run uuid.UUID, fence int64) *runCopy {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	current := d.copies[run]
	if current == nil {
		// frames of a pair whose `settled` waits are taken also after its copy closed: the copy's
		// bound and the wait's are two clocks (B163)
		if entry := d.settles[settlePair{agent: key, assignment: run, fence: fence}]; entry != nil && entry.waiting {
			return d.reclaimLog(run, dispatched{agent: key, fence: fence}, entry.generation)
		}
		owner, owned := d.running[run]
		if !owned || owner.agent != key || owner.fence != fence {
			return nil
		}
	} else if current.agent != key || current.fence != fence {
		return nil
	}
	if current = d.claimLog(run, dispatched{agent: key, fence: fence}, d.generationOf(run, fence)); current.copier == nil {
		return nil
	}
	return current
}

// reclaimLog opens an ended log's copy again, nil where another writer has the log. The caller
// holds the mutex.
func (d *AgentDispatch) reclaimLog(run uuid.UUID, owner dispatched, generation int64) *runCopy {
	d.endLogIn(run, owner, generation, logCompletion)
	if current := d.copies[run]; current != nil && current.fence == owner.fence && current.copier != nil {
		return current
	}
	return nil
}

// Append writes a frame into the copy, which has its copier.
func (c *runCopy) Append(offset int64, data []byte) (int64, error) {
	return c.copier.Append(offset, data)
}

// copyOf is the run's copy now, nil for none.
func (d *AgentDispatch) copyOf(run uuid.UUID) *runCopy {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.copies[run]
}

// copied notes that the copy of the run's log holds size bytes: a verdict waiting for them is
// tried, and the copy of an ended run whose agent closed its file at no more than size closes,
// unless another has taken its place meanwhile.
func (d *AgentDispatch) copied(run uuid.UUID, measured *runCopy, size int64) {
	send := func() {}
	defer func() { send() }() // once unlocked
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for registered, verdict := range d.verdicts {
		if registered.run == run {
			signal(verdict.wake)
		}
	}
	send = d.decide(settlePair{agent: measured.agent, assignment: run, fence: measured.fence})
	if current := d.copies[run]; current != nil && current == measured {
		if size > current.holds {
			current.holds, current.grewAt = size, time.Now()
		}
		if current.ending && current.complete(size) {
			d.finishCopy(run)
		}
	}
}

// complete says whether a copy of size bytes has all that is to come: what the agent's logEnd
// named, or the recorded length it was claimed for.
func (c *runCopy) complete(size int64) bool {
	return c.end >= 0 && size >= c.end || c.length != nil && size >= *c.length
}

// copySize is the bytes the leader has of the run's log: its copy's, else its file's (a copy of an
// earlier leader, or none).
func (d *AgentDispatch) copySize(run uuid.UUID) int64 {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.copySizeLocked(run)
}

// copySizeLocked is copySize; the caller holds the mutex. A copy knows which log it copies; the
// dispatch may have forgotten its unit, or never held it (after a restart).
func (d *AgentDispatch) copySizeLocked(run uuid.UUID) int64 {
	if current := d.copies[run]; current != nil {
		return d.logSizeLocked(run, current.generation)
	}
	return d.logSizeLocked(run, d.generationOf(run, d.running[run].fence))
}

// logSizeLocked is the bytes the leader has of one generation of a log: its copy's, else its
// file's; the caller holds the mutex.
func (d *AgentDispatch) logSizeLocked(run uuid.UUID, generation int64) int64 {
	if current := d.copies[run]; current != nil && current.copier != nil && current.generation == generation {
		return current.copier.Size()
	}
	information, err := os.Stat(d.logs.PathOf(run, generation))
	if err != nil {
		return 0
	}
	return information.Size()
}

// askResend asks the agent for the run's log from offset on (B89): what the copy measured lacks, nil
// for a run without one. Nothing once another copy has taken its place.
func (d *AgentDispatch) askResend(key, run uuid.UUID, offset int64, measured *runCopy) {
	d.mutex.Lock()
	agent := d.agents[key]
	current := d.copies[run]
	if current != measured {
		agent = nil
	} else if current != nil && agent != nil {
		if current.asked == offset && current.askedOf == agent.generation && time.Since(current.askedAt) < resendAgain {
			agent = nil // asked already: the agent is sending from there
		} else {
			current.asked, current.askedOf, current.askedAt = offset, agent.generation, time.Now()
		}
	}
	d.mutex.Unlock()
	if agent != nil {
		agent.send(protocol.Resend{Type: protocol.TypeResend, Assignment: run, Offset: offset})
	}
}

// logNeeded is how much of the run's log the copy must hold before the agent's verdict is
// written (B89): the length finished reports, at most a copy's bound, and nothing for a report
// that is no running assignment of the agent with that fence: the record refuses it anyway.
func (d *AgentDispatch) logNeeded(key uuid.UUID, finished protocol.Finished) int64 {
	d.mutex.Lock()
	owner, owned := d.running[finished.Assignment]
	d.mutex.Unlock()
	if !owned || owner.agent != key || owner.fence != finished.Fence {
		return 0
	}
	return min(finished.LogBytes, d.logs.CopyBound())
}

// endLog takes the agent's logEnd: the copy of the ended run closes once it has the bytes, which
// are asked for when it lacks them (B89).
func (d *AgentDispatch) endLog(key uuid.UUID, end protocol.LogEnd) {
	send := func() {}
	defer func() { send() }() // once unlocked
	d.mutex.Lock()
	pair := settlePair{agent: key, assignment: end.Assignment, fence: end.Fence}
	if entry := d.settles[pair]; entry != nil {
		entry.end = end.Bytes
	}
	current := d.copies[end.Assignment]
	if current == nil {
		if owner, owned := d.running[end.Assignment]; owned && owner.agent == key && owner.fence == end.Fence {
			current = &runCopy{agent: key, fence: end.Fence, generation: d.generationOf(end.Assignment, end.Fence), end: -1, asked: -1}
			d.copies[end.Assignment] = current
		}
	}
	if current == nil || current.agent != key || current.fence != end.Fence {
		send = d.decide(pair)
		d.mutex.Unlock()
		return
	}
	current.end = end.Bytes
	size := d.logSizeLocked(end.Assignment, current.generation)
	send = d.decide(pair)
	d.mutex.Unlock()
	if size < end.Bytes {
		d.askResend(key, end.Assignment, size, current)
		return
	}
	d.copied(end.Assignment, current, size)
}

// keepEmptyLog gives a log reported empty its file, before its verdict is recorded: it is a log,
// and a run answered from this one reads it (B74). A copy's file opens with its first part, so
// none would come of a command that wrote nothing. The write is outside the dispatch's lock.
func (d *AgentDispatch) keepEmptyLog(key, run uuid.UUID, fence int64) {
	current := d.copierOf(key, run, fence)
	if current == nil {
		return
	}
	if _, err := current.Append(0, nil); err != nil && !errors.Is(err, runlog.ErrClosed) {
		we := wideevent.Begin(d.emitter, "run.log_copy")
		we.UUID("run.id", run).Failure(err)
		we.Emit()
	}
}

// endCopy starts the completion of an ended run's copy (B89): frames of its last fence are taken
// until the agent's logEnd, or logCompletion. The caller holds the mutex.
func (d *AgentDispatch) endCopy(run uuid.UUID, owner dispatched) {
	d.endCopyIn(run, owner, logCompletion)
}

// endCopyOf is endCopy for a run whose end the record holds: the bound runs from that end, and a
// copy whose bound passed, or which no agent owes a logEnd, closes at once. The caller holds the
// mutex.
func (d *AgentDispatch) endCopyOf(ended model.Run, owner dispatched) {
	endedAt := cmp.Or(ended.FinishedAt, ended.CancelledAt)
	switch {
	case owesNoLogEnd(ended):
		d.closeCopyUpTo(ended.ID, owner.fence)
	case endedAt == nil:
		d.endCopy(ended.ID, owner)
	case time.Until(endedAt.Add(logCompletion)) > 0:
		d.endCopyIn(ended.ID, owner, time.Until(endedAt.Add(logCompletion)))
	default:
		d.closeCopyUpTo(ended.ID, owner.fence)
	}
}

// owesNoLogEnd says whether the server gave the run up because its agent lost it: the agent is
// gone, revoked, abandoned the run or restarted without it, so no logEnd is waited for (B89). A verdict of
// the agent's own with such a summary is no give-up: its log's tail is still owed.
func owesNoLogEnd(ended model.Run) bool {
	return ended.Assignment != nil && lostItsLog(ended.Assignment.State, ended.Summary)
}

// lostItsLog says whether an assignment was given up with its agent, which sends nothing more.
func lostItsLog(state model.AssignmentState, summary string) bool {
	return state == model.AssignmentStateGivenUp &&
		(summary == model.SummaryLostAgent || summary == model.SummaryAgentRestarted || summary == model.SummaryAgentRevoked)
}

// endCopyIn is endCopy with the completion's bound after delay; the caller holds the mutex.
func (d *AgentDispatch) endCopyIn(run uuid.UUID, owner dispatched, delay time.Duration) {
	if _, claimed := d.claims[logClaimKey{run, owner.fence}]; claimed {
		return // a claim has the log's copy, or nothing is waited for (B163)
	}
	d.endLogIn(run, owner, cmp.Or(owner.generation, d.generationOf(run, owner.fence)), delay)
}

// endLogIn ends the copy of one generation of a log after delay. An end of an earlier fence than
// the copy's changes nothing: it touches its own fence's log alone. The caller holds the mutex.
func (d *AgentDispatch) endLogIn(run uuid.UUID, owner dispatched, generation int64, delay time.Duration) {
	if current := d.copies[run]; current != nil && current.fence != owner.fence {
		if current.fence > owner.fence {
			return
		}
		d.finishCopy(run)
	}
	current := d.claimLog(run, owner, generation) // the followers wait for its end, not for none
	if current.ending {
		return
	}
	current.ending = true
	if d.stopped {
		return // the server stops: nothing is armed after
	}
	d.armCopyEnd(run, current, delay)
	if current.copier != nil && current.complete(current.copier.Size()) {
		d.finishCopy(run)
	}
}

// armCopyEnd closes the ended copy after delay, a claimed one not within copySettling of its last
// byte. The caller holds the mutex.
func (d *AgentDispatch) armCopyEnd(run uuid.UUID, current *runCopy, delay time.Duration) {
	current.stop = d.afterFunc(delay, func() {
		d.mutex.Lock()
		defer d.mutex.Unlock()
		switch left := copySettling - time.Since(current.grewAt); {
		case d.copies[run] != current:
		case current.asking && !d.stopped:
			current.overdue = true // the claim's question ends it, with what comes (answered)
		case current.claimed && left > 0 && !d.stopped:
			d.armCopyEnd(run, current, left)
		default:
			d.finishCopy(run)
		}
	})
}

// releaseLost closes the copy of a build's or unit's log given up with its agent, which sends
// nothing more: its claim would only hold readers and the run's log back (B89, B128).
func (d *AgentDispatch) releaseLost(assignment model.Assignment) {
	if !lostItsLog(assignment.State, assignment.Outcome.Summary) {
		return
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.closeCopyUpTo(assignment.ID, assignment.Fence)
}

// OwesLog implements Agents: from the assignment until the run is withdrawn or settled, the
// copy of its log may not have opened yet; afterwards the copy's writer says it.
func (d *AgentDispatch) OwesLog(run uuid.UUID) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	_, running := d.running[run]
	_, settling := d.settling[run]
	_, writing := d.writing[run]
	current := d.copies[run]
	return running || settling || writing || current != nil && current.copier == nil
}

// closeCopyUpTo closes the run's copy for an end of fence. A later fence's copy is another
// taking's and stays: an end may be read, or retried, after the unit was taken again (B143). So does
// the copy of a standing claim, which asks the other servers and ends itself (B163). The caller
// holds the mutex.
func (d *AgentDispatch) closeCopyUpTo(run uuid.UUID, fence int64) {
	if current := d.copies[run]; current != nil && current.fence <= fence && !d.standingLocked(logClaimKey{run, current.fence}) {
		d.finishCopy(run)
	}
}

// finishCopy ends the run's copy, in whatever way it ends, so B72's end frame follows its last
// byte; the caller holds the mutex. An ended copy's claim is over with it, and a logEnd the copy
// reached is remembered for this leading period: a file that has as much is claimed by nobody, also
// where the record counts more (B163).
func (d *AgentDispatch) finishCopy(run uuid.UUID) {
	current := d.copies[run]
	if current == nil {
		return
	}
	key := logClaimKey{run, current.fence}
	if d.mender != nil && current.end >= 0 && d.logSizeLocked(run, current.generation) >= min(current.end, d.logs.CopyBound()) {
		d.reached[key] = min(current.end, d.logs.CopyBound())
		d.rememberLocked(key)
	}
	delete(d.copies, run)
	if d.standingLocked(key) && current.ending {
		d.claims[key] = claimOver // over, and remembered: nobody makes it anew
		d.rememberLocked(key)
	}
	if current.stop != nil {
		current.stop()
	}
	if current.copier != nil {
		if err := current.copier.Close(); err != nil {
			we := wideevent.Begin(d.emitter, "run.log_copy")
			we.UUID("run.id", run).Failure(err)
			we.Emit()
		}
	}
}

func (d *AgentDispatch) logCopyFailed(run uuid.UUID, err error) {
	we := wideevent.Begin(d.emitter, "run.log_copy")
	we.UUID("run.id", run).Failure(err)
	we.Emit()
}
