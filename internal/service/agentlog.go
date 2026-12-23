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
	ending bool
	stop   func() bool // the logCompletion timer of an ended run
	end    int64       // the length of the agent's closed file (logEnd), -1 before
	// asked is the offset the last resend asked for, at askedAt: a gap is asked for once until
	// the copy moves past it or resendAgain passed.
	asked   int64
	askedAt time.Time
}

// resendAgain is how long a resend of one offset stands before it is asked again.
const resendAgain = 2 * time.Second

// logCompletion bounds how long the copy of an ended run waits for the agent's logEnd (B89).
const logCompletion = 60 * time.Second

// adopt takes the run as the agent's assignment of fence, as the record shows it, and binds its
// log copy to that fence (B89): an assignment whose commit's answer was lost, or one whose image
// moved, has a higher fence than the copy an earlier one's logEnd or bytes opened, which would
// drop every frame of the current one. The copy of an ended run stays with its last fence. The
// caller holds the mutex.
func (d *AgentDispatch) adopt(run, key uuid.UUID, fence int64, project uuid.UUID) {
	d.running[run] = dispatched{agent: key, fence: fence, project: project}
	if current := d.copies[run]; current != nil && current.agent == key && current.fence < fence && !current.ending {
		current.fence, current.end, current.asked = fence, -1, -1
	}
}

// ReceivedLog implements AgentObserver: a binary frame of a run's log. A frame of the agent's own
// assignment of the run lands at the copy's end; one after the end asks for the bytes before it
// (`resend`); a frame of another agent or fence is dropped. A frame that does not decode is an
// error: the connection closes with 1007.
func (d *AgentDispatch) ReceivedLog(key uuid.UUID, _ int64, frame []byte) error {
	log, err := protocol.DecodeLog(frame)
	if err != nil {
		return err
	}
	copier := d.copierOf(key, log.Assignment, log.Fence)
	if copier == nil {
		return nil
	}
	size, err := copier.Append(log.Offset, log.Data)
	switch {
	case errors.Is(err, runlog.ErrGap):
		d.askResend(key, log.Assignment, size)
	case err != nil && !errors.Is(err, runlog.ErrClosed):
		we := wideevent.Begin(d.emitter, "run.log_copy")
		we.UUID("run.id", log.Assignment).UUID("agent.key", key).Failure(err)
		we.Emit()
	}
	d.copied(log.Assignment, size)
	return nil
}

// copierOf is the copy of the run's log for a frame of the agent's assignment of fence, opened at
// its first frame; nil for a frame of another agent or fence, or of a run no agent owns.
func (d *AgentDispatch) copierOf(key, run uuid.UUID, fence int64) *runlog.Copier {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	current := d.copies[run]
	if current == nil {
		owner, owned := d.running[run]
		if !owned || owner.agent != key || owner.fence != fence {
			return nil
		}
		current = &runCopy{agent: key, fence: fence, end: -1, asked: -1}
		d.copies[run] = current
	}
	if current.agent != key || current.fence != fence {
		return nil
	}
	if current.copier == nil {
		copier, err := d.logs.Copy(run)
		if err != nil {
			return nil // another writer has the log: none of this assignment
		}
		current.copier = copier
	}
	return current.copier
}

// copied notes that the run's copy holds size bytes: a verdict waiting for them is tried, and the
// copy of an ended run whose agent closed its file at no more than size closes.
func (d *AgentDispatch) copied(run uuid.UUID, size int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for registered, verdict := range d.verdicts {
		if registered.run == run {
			signal(verdict.wake)
		}
	}
	if current := d.copies[run]; current != nil && current.ending && current.end >= 0 && size >= current.end {
		d.closeCopy(run)
	}
}

// copySize is the bytes the leader has of the run's log: its copy's, else its file's (a copy of an
// earlier leader, or none).
func (d *AgentDispatch) copySize(run uuid.UUID) int64 {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.copySizeLocked(run)
}

// copySizeLocked is copySize; the caller holds the mutex.
func (d *AgentDispatch) copySizeLocked(run uuid.UUID) int64 {
	if current := d.copies[run]; current != nil && current.copier != nil {
		return current.copier.Size()
	}
	information, err := os.Stat(d.logs.Path(run))
	if err != nil {
		return 0
	}
	return information.Size()
}

// askResend asks the agent for the run's log from offset on (B89).
func (d *AgentDispatch) askResend(key, run uuid.UUID, offset int64) {
	d.mutex.Lock()
	agent := d.agents[key]
	if current := d.copies[run]; current != nil {
		if current.asked == offset && time.Since(current.askedAt) < resendAgain {
			agent = nil // asked already: the agent is sending from there
		} else {
			current.asked, current.askedAt = offset, time.Now()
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
	d.mutex.Lock()
	current := d.copies[end.Assignment]
	if current == nil {
		if owner, owned := d.running[end.Assignment]; owned && owner.agent == key && owner.fence == end.Fence {
			current = &runCopy{agent: key, fence: end.Fence, end: -1, asked: -1}
			d.copies[end.Assignment] = current
		}
	}
	if current == nil || current.agent != key || current.fence != end.Fence {
		d.mutex.Unlock()
		return
	}
	current.end = end.Bytes
	d.mutex.Unlock()
	if size := d.copySize(end.Assignment); size < end.Bytes {
		d.askResend(key, end.Assignment, size)
		return
	}
	d.copied(end.Assignment, d.copySize(end.Assignment))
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
		d.closeCopy(ended.ID)
	case endedAt == nil:
		d.endCopy(ended.ID, owner)
	case time.Until(endedAt.Add(logCompletion)) > 0:
		d.endCopyIn(ended.ID, owner, time.Until(endedAt.Add(logCompletion)))
	default:
		d.closeCopy(ended.ID)
	}
}

// owesNoLogEnd says whether the server gave the run up because its agent lost it: the agent is
// gone, revoked, abandoned the run or restarted without it, so no logEnd is waited for (B89). A verdict of
// the agent's own with such a summary is no give-up: its log's tail is still owed.
func owesNoLogEnd(ended model.Run) bool {
	return ended.Assignment != nil && ended.Assignment.State == model.AssignmentStateGivenUp &&
		(ended.Summary == model.SummaryLostAgent || ended.Summary == model.SummaryAgentRestarted || ended.Summary == model.SummaryAgentRevoked)
}

// endCopyIn is endCopy with the completion's bound after delay; the caller holds the mutex.
func (d *AgentDispatch) endCopyIn(run uuid.UUID, owner dispatched, delay time.Duration) {
	current := d.copies[run]
	if current == nil {
		current = &runCopy{agent: owner.agent, fence: owner.fence, end: -1, asked: -1}
		d.copies[run] = current
	}
	if current.ending {
		return
	}
	current.ending = true
	if current.copier == nil {
		if copier, err := d.logs.Copy(run); err == nil {
			current.copier = copier // the followers wait for its end, not for none
		}
	}
	if d.stopped {
		return // the server stops: nothing is armed after
	}
	current.stop = d.afterFunc(delay, func() {
		d.mutex.Lock()
		defer d.mutex.Unlock()
		if d.copies[run] == current {
			d.closeCopy(run)
		}
	})
	if current.end >= 0 && current.copier != nil && current.copier.Size() >= current.end {
		d.closeCopy(run)
	}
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

// closeCopy closes the run's copy, so B72's end frame follows its last byte; the caller holds the
// mutex.
func (d *AgentDispatch) closeCopy(run uuid.UUID) {
	current := d.copies[run]
	if current == nil {
		return
	}
	delete(d.copies, run)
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
