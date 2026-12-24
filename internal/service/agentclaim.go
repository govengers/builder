package service

import (
	"context"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

const (
	// takeoverWindow is how far back a new leader takes up the ended logs that are short (B163).
	takeoverWindow = 10 * time.Minute
	// takeoverLogWait is how long after its start a leader claims a short log at least, so that
	// an agent that still has it can come back with it.
	takeoverLogWait = 15 * time.Second
)

// logClaimKey names what has one claim in a leading period: a log and the fence it is written under.
type logClaimKey struct {
	log   uuid.UUID
	fence int64
}

// claimState is what a leading period knows of a claimed log; the zero is nothing.
type claimState int

const (
	claimStands claimState = iota + 1 // it waits for the log
	claimOver                         // nothing is waited for, and none is made anew
	logWhole                          // the log was as long as recorded here: claimed only if that changes
)

// claim is one log the dispatch just claimed.
type claim struct {
	log  OwedLog
	copy *runCopy
	// size is what the copy held, expired that nothing is waited for: the other servers are asked
	// once and the claim ends. opened says that the claim opened the copy, which goes with it
	// then; one an agent's frames opened before stays.
	size            int64
	expired, opened bool
}

// claimOwed claims every one of the logs that is not whole here: the copy takes the frames of the
// agent's fence, what the other servers have, and ends once the log is whole, at the agent's
// logEnd or at its bound: logCompletion after the log's end, and at least takeoverLogWait after
// this leading period began. A log has one claim in a leading period, made here: one claimed
// already is left as it is, and one whose claim is over is not claimed anew.
func (d *AgentDispatch) claimOwed(ctx context.Context, logs []OwedLog) {
	d.mutex.Lock()
	var claimed []claim
	for _, log := range logs {
		if taken, found := d.claimLocked(log); found {
			claimed = append(claimed, taken)
		}
	}
	d.mutex.Unlock()
	var asking sync.WaitGroup
	for _, taken := range claimed {
		asking.Go(func() {
			defer func() { _ = recover() }() // CON-001: a panic only loses these bytes
			d.completeClaim(ctx, taken)
		})
	}
	asking.Wait()
}

// claimLocked claims one log, false for one that needs no claim or had one; the caller holds the
// mutex.
func (d *AgentDispatch) claimLocked(log OwedLog) (claim, bool) {
	key := logClaimKey{log.ID, log.Fence}
	current := d.copies[log.ID]
	if d.stopped || log.Agent == uuid.Nil || current != nil && current.fence > log.Fence {
		return claim{}, false
	}
	size := d.logSizeLocked(log.ID, log.Generation)
	var length *int64
	if log.Length != nil {
		if length = new(min(*log.Length, d.logs.CopyBound())); size >= *length {
			d.wholeLocked(key)
			return claim{}, false
		}
	}
	if state := d.claims[key]; state == claimStands || state == claimOver {
		return claim{}, false
	}
	if d.nothingComesLocked(key, log, size) {
		d.quietLocked(key)
		return claim{}, false
	}
	left := d.claimLeft(log.EndedAt)
	taken := claim{log: log, size: size, expired: log.Lost || left <= 0, opened: current == nil || current.fence < log.Fence}
	if taken.expired {
		left = logCompletion // completeClaim ends it once the others answered
	}
	d.claims[key] = claimStands
	armed := current != nil && current.fence == log.Fence && current.ending
	d.endLogIn(log.ID, dispatched{agent: log.Agent, fence: log.Fence}, log.Generation, left)
	current = d.copies[log.ID]
	if current == nil || current.fence != log.Fence || current.copier == nil {
		if d.claims[key] == claimStands {
			delete(d.claims, key) // another writer has the log: it is claimed once that one is gone
		}
		return claim{}, false
	}
	current.length, current.claimed, current.asking = length, true, true // asking until completeClaim
	current.copier.Awaited()                                             // a welcome may have found nobody waiting
	if armed {
		// the claim's bound holds, whatever armed the copy before
		if current.stop != nil {
			current.stop()
		}
		d.armCopyEnd(log.ID, current, left)
	}
	taken.copy = current
	return taken, true
}

// wholeLocked ends what still waits for a log that is as long as recorded: nothing is waited for,
// and nothing is to be asked for. The caller holds the mutex.
func (d *AgentDispatch) wholeLocked(key logClaimKey) {
	d.claims[key] = logWhole
	d.rememberLocked(key)
	if current := d.copies[key.log]; current != nil && current.fence == key.fence {
		d.finishCopy(key.log)
	}
}

// standingLocked says whether the log has a claim that is not over; the caller holds the mutex.
func (d *AgentDispatch) standingLocked(key logClaimKey) bool {
	return d.claims[key] == claimStands
}

// owedLocked is where an execution's log becomes owed: as the dispatch learns of the record's end,
// and before anything completes a reader that is there already (B163). It claims the log or sees
// that it is whole, and answers what completes the claim, to be called without the lock. The caller
// holds the mutex.
func (d *AgentDispatch) owedLocked(log OwedLog) (complete func()) {
	nothing := func() {}
	if d.mender == nil {
		return nothing
	}
	taken, claimed := d.claimLocked(log)
	if !claimed {
		return nothing
	}
	ctx := d.leadingContext() // a pause ends what it started (B162)
	return func() {
		go func() {
			defer func() { _ = recover() }() // CON-001: a panic only loses these bytes
			d.completeClaim(ctx, taken)
		}()
	}
}

// rememberLocked notes when what is known of a log was last decided, and forgets what was decided a
// takeover window ago or longer: a log forgotten is claimed again only past its deadline, so no
// reader waits for it, and the other servers are asked once more. A standing claim is never
// forgotten. The caller holds the mutex.
func (d *AgentDispatch) rememberLocked(key logClaimKey) {
	now := time.Now()
	if now.Sub(d.swept) >= takeoverWindow {
		for known, at := range d.decided {
			if now.Sub(at) >= takeoverWindow && !d.standingLocked(known) {
				delete(d.claims, known)
				delete(d.reached, known)
				delete(d.decided, known)
			}
		}
		d.swept = now
	}
	d.decided[key] = now
}

// forgetDecidedLogs drops what is known of claimed logs, at a pause with standbys: an end read
// before it may be gone after it while the same fence runs on, so who needs a log then decides anew
// (B162). A claim that stood rests on such an end too: its copy stays and its timer ends it, and
// nothing is recorded then. The caller holds the mutex.
func (d *AgentDispatch) forgetDecidedLogs() {
	clear(d.claims)
	clear(d.reached)
	clear(d.decided)
}

// nothingComesLocked says whether nothing is to be waited for of a log of size bytes here: the
// agent's logEnd named no more than that, or, without a recorded length to compare with, it ended
// longer than a takeover window ago and has a file here. The caller holds the mutex.
func (d *AgentDispatch) nothingComesLocked(key logClaimKey, log OwedLog, size int64) bool {
	if end, ended := d.reached[key]; ended && size >= end {
		return true
	}
	if log.Length != nil || log.EndedAt == nil || time.Since(*log.EndedAt) <= takeoverWindow {
		return false
	}
	_, err := os.Stat(d.logs.PathOf(log.ID, log.Generation)) // an empty file is one too
	return err == nil
}

// claimLeft is how long the claim of a log that ended then has to stand.
func (d *AgentDispatch) claimLeft(ended *time.Time) time.Duration {
	deadline := d.ledSince.Add(takeoverLogWait)
	if ended != nil && ended.Add(logCompletion).After(deadline) {
		deadline = ended.Add(logCompletion)
	}
	return time.Until(deadline)
}

// overLocked ends the log's claim: the other servers were asked, and nothing is waited for. The
// caller holds the mutex.
func (d *AgentDispatch) overLocked(key logClaimKey) {
	d.claims[key] = claimOver
	d.rememberLocked(key)
	d.quietLocked(key)
}

// quietLocked has a copy of the log take what comes without anybody waiting for it; the caller
// holds the mutex.
func (d *AgentDispatch) quietLocked(key logClaimKey) {
	if current := d.copies[key.log]; current != nil && current.fence == key.fence && current.copier != nil {
		current.copier.Late()
	}
}

// completeClaim brings a claimed log what the other servers have, ends one nothing is waited for,
// and else asks the agent, if it is connected, for the rest.
func (d *AgentDispatch) completeClaim(ctx context.Context, taken claim) {
	log, size := taken.log, taken.size
	defer d.answered(log.ID, taken.copy)
	want := d.logs.CopyBound()
	if log.Length != nil {
		want = min(want, *log.Length)
	}
	if fetched := d.mender.fetch(ctx, log.ID, log.Generation, size, want-size); len(fetched) > 0 {
		added, err := taken.copy.Append(size, fetched)
		if err != nil {
			d.logCopyFailed(log.ID, err)
		}
		size = added
		d.copied(log.ID, taken.copy, size)
	}
	if !taken.expired {
		if log.Length == nil {
			return // the welcome asks for what the agent has of it
		}
		d.askResend(log.Agent, log.ID, size, taken.copy)
		return
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	switch {
	case d.copies[log.ID] != taken.copy:
	case taken.opened || log.Lost:
		d.finishCopy(log.ID)
	case d.standingLocked(logClaimKey{log.ID, log.Fence}): // not where a pause forgot the claim meanwhile
		d.overLocked(logClaimKey{log.ID, log.Fence})
	}
}

// answered notes that the claim's question to the other servers is over: a claim whose time ran
// out meanwhile ends now, as its timer would have ended it.
func (d *AgentDispatch) answered(run uuid.UUID, claimed *runCopy) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	claimed.asking = false
	if claimed.overdue && d.copies[run] == claimed {
		claimed.overdue = false
		d.armCopyEnd(run, claimed, 0)
	}
}

// recoveredLogs are the logs of the ended runs, builds and units a leading period begins with.
func recoveredLogs(runs []model.Run, units []model.Assignment) []OwedLog {
	logs := make([]OwedLog, 0, len(runs)+len(units))
	for _, run := range runs {
		if log, found := runLogOf(run); found {
			logs = append(logs, log)
		}
	}
	for _, unit := range units {
		if log, found := assignmentLogOf(unit); found {
			logs = append(logs, log)
		}
	}
	return logs
}
