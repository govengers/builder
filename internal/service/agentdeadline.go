package service

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// The bounds of a running run on an agent beside its recipe's timeout (B85's backstop): the
// agent bounds a cold preparation at 10 minutes, so 15 before and 5 after.
const (
	backstopBefore = 15 * time.Minute
	backstopAfter  = 5 * time.Minute
)

// deadline is an armed grace or backstop: its timer's stop. A callback acts only while its own
// deadline is still the registered one, so a callback that fired before a newer deadline was armed
// neither removes that one nor acts.
type deadline struct {
	stop func() bool
	// overdue is its callback's work, kept when it fired in a pause: the pause's end runs it,
	// unless the resume armed a newer deadline in its place.
	overdue func()
}

// takeOverdue answers the work of the deadlines that fired in the pause; the caller holds the
// mutex.
func (d *AgentDispatch) takeOverdue() []func() {
	var overdue []func()
	for _, armed := range d.graces {
		if armed.overdue != nil {
			overdue, armed.overdue = append(overdue, armed.overdue), nil
		}
	}
	for _, armed := range d.backstops {
		if armed.overdue != nil {
			overdue, armed.overdue = append(overdue, armed.overdue), nil
		}
	}
	return overdue
}

// armGrace arms the agent's grace from now (B85): the later of the end of its connection and the
// leader's acquisition, whichever the caller stands at. The caller holds the mutex.
func (d *AgentDispatch) armGrace(key uuid.UUID) {
	d.armGraceIn(key, d.hub.Grace())
}

// armGraceIn arms the agent's grace after delay; the caller holds the mutex.
func (d *AgentDispatch) armGraceIn(key uuid.UUID, delay time.Duration) {
	d.disarmGrace(key)
	if d.stopped {
		return
	}
	armed := &deadline{}
	armed.stop = d.afterFunc(delay, func() { d.graceEnded(key, armed) })
	d.graces[key] = armed
}

// disarmGrace stops the agent's grace; the caller holds the mutex.
func (d *AgentDispatch) disarmGrace(key uuid.UUID) {
	if armed, found := d.graces[key]; found {
		armed.stop()
		delete(d.graces, key)
	}
}

// graceEnded gives the agent's running runs away (`errored` "lost the agent", B85) while armed is
// still its grace: not once the agent connected, a newer grace was armed or the server stopped,
// and not in a pause: the resume arms the grace again from its acquisition, and one that fires
// before the pause ends waits for its end.
func (d *AgentDispatch) graceEnded(key uuid.UUID, armed *deadline) {
	d.mutex.Lock()
	if d.graces[key] != armed {
		d.mutex.Unlock()
		return
	}
	ctx := d.ctx
	if ctx == nil && !d.paused && !d.stopped {
		armed.stop = d.afterFunc(assignRetry, func() { d.graceEnded(key, armed) }) // Run has not begun yet
		d.mutex.Unlock()
		return
	}
	_, connected := d.agents[key]
	if d.paused && !d.stopped && !connected {
		armed.overdue = func() { d.graceEnded(key, armed) }
		d.mutex.Unlock()
		return
	}
	skip := connected || d.stopped || ctx == nil || ctx.Err() != nil
	if skip {
		delete(d.graces, key)
	}
	d.mutex.Unlock()
	if skip {
		return
	}
	// The grace stays registered while its runs are given up: a hello or a newer grace ends it.
	d.giveUpAll(ctx, runEnd{agent: key, summary: model.SummaryLostAgent, absent: true, valid: func() bool {
		_, connected := d.agents[key]
		return d.graces[key] == armed && !connected && !d.paused
	}})
	d.mutex.Lock()
	if d.graces[key] == armed {
		delete(d.graces, key)
	}
	d.mutex.Unlock()
}

// armBackstop arms the run's backstop (B85): its start plus 15 minutes, its recipe's timeout and 5
// minutes; a run still running on its agent then is `errored` "the agent did not report". The
// caller holds the mutex.
func (d *AgentDispatch) armBackstop(run model.Run) {
	if run.AgentID == nil || run.StartedAt == nil {
		return
	}
	d.armBackstopIn(run.ID, *run.AgentID, run.Fence(), time.Until(run.StartedAt.Add(backstopBefore+run.Recipe.Timeout+backstopAfter)))
}

// armBackstopIn arms the backstop of the run's assignment of fence after delay; the caller holds
// the mutex.
func (d *AgentDispatch) armBackstopIn(id, key uuid.UUID, fence int64, delay time.Duration) {
	d.armEndIn(id, key, fence, delay, model.SummaryAgentDidNotReport)
}

// armEndIn arms the give-up of an assignment of fence with summary after delay, in its backstop's
// place; the caller holds the mutex.
func (d *AgentDispatch) armEndIn(id, key uuid.UUID, fence int64, delay time.Duration, summary string) {
	d.disarmBackstop(id)
	if d.stopped {
		return
	}
	armed := &deadline{}
	var expired func()
	expired = func() {
		d.mutex.Lock()
		if d.backstops[id] != armed {
			d.mutex.Unlock()
			return
		}
		ctx, paused, stopped := d.ctx, d.paused, d.stopped
		if ctx == nil && !paused && !stopped {
			d.armEndIn(id, key, fence, assignRetry, summary) // Run has not begun yet
			d.mutex.Unlock()
			return
		}
		if paused && !stopped {
			armed.overdue = expired
			d.mutex.Unlock()
			return
		}
		d.mutex.Unlock()
		if ctx != nil && ctx.Err() == nil && !stopped {
			d.giveUp(ctx, runEnd{run: id, agent: key, fence: fence, summary: summary, valid: func() bool {
				return d.backstops[id] == armed && !d.paused
			}})
		}
		d.mutex.Lock()
		if d.backstops[id] == armed {
			delete(d.backstops, id)
		}
		d.mutex.Unlock()
	}
	armed.stop = d.afterFunc(max(delay, 0), expired)
	d.backstops[id] = armed
}

// disarmBackstop stops the run's backstop; the caller holds the mutex.
func (d *AgentDispatch) disarmBackstop(run uuid.UUID) {
	if armed, found := d.backstops[run]; found {
		armed.stop()
		delete(d.backstops, run)
	}
}

// armFromRecord arms, from the record's running runs of agents, the grace of every agent without
// a connection and the backstop of every run (B85): at the start and at every resume, never from
// memory. The caller holds the mutex.
func (d *AgentDispatch) armFromRecord(running []model.Run) {
	disconnected := map[uuid.UUID]bool{}
	for _, run := range running {
		// A units run's deadlines are its build's and units'; a run registered at a later fence than
		// read has its backstop.
		if run.AgentID == nil || run.IsUnits() || d.running[run.ID].fence > run.Fence() {
			continue
		}
		d.armBackstop(run)
		if _, connected := d.agents[*run.AgentID]; !connected {
			disconnected[*run.AgentID] = true
		}
	}
	for key := range disconnected {
		d.armGrace(key)
	}
}

// Owners implements AgentObserver: the agents that own running runs, or have units runs pinned
// to them.
func (d *AgentDispatch) Owners() []uuid.UUID {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.ownersLocked()
}

// ownersLocked is Owners; the caller holds the mutex.
func (d *AgentDispatch) ownersLocked() []uuid.UUID {
	var owners []uuid.UUID
	for _, owner := range d.running {
		if !slices.Contains(owners, owner.agent) {
			owners = append(owners, owner.agent)
		}
	}
	for _, run := range d.unitRuns {
		if run.AgentID != nil && !slices.Contains(owners, *run.AgentID) {
			owners = append(owners, *run.AgentID)
		}
	}
	return owners
}

// Revoked implements AgentObserver: the running runs of an agent whose key was revoked are
// `errored` "the agent's key was revoked" at once, without the grace (B82); a failed read of them
// is tried again with backoff while the server lives.
func (d *AgentDispatch) Revoked(key uuid.UUID) {
	d.mutex.Lock()
	d.disarmGrace(key)
	ctx := d.ctx
	if ctx == nil {
		d.revoking[key] = true // a check at the start, before Run: kept until the dispatch serves
	}
	d.mutex.Unlock()
	if ctx != nil {
		go d.giveUpAll(ctx, runEnd{agent: key, summary: model.SummaryAgentRevoked})
	}
}

// giveUpAll gives up every running run of the end's agent as end says: the read of its runs and
// each guarded write tried again with backoff while the server lives and end.valid, if set, holds
// (under the mutex).
func (d *AgentDispatch) giveUpAll(ctx context.Context, end runEnd) {
	key, summary, valid := end.agent, end.summary, end.valid
	errStopped := errors.New("stopped")
	var running []model.Run
	var units []model.Assignment
	_, err := retry(ctx, func() error {
		if !d.stillValid(valid) {
			return errStopped
		}
		reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
		defer cancel()
		var err error
		if running, err = d.runningOf(reading, key); err != nil {
			return err
		}
		if d.heldUnitsOf == nil {
			return nil // a dispatch without units (a test's)
		}
		units, err = d.heldUnitsOf(reading, key)
		return err
	}, func(err error) bool { return finalError(err) || errors.Is(err, errStopped) })
	if err != nil {
		if !errors.Is(err, errStopped) && ctx.Err() == nil {
			we := wideevent.Begin(d.emitter, "agent.give_up")
			we.UUID("agent.key", key).String("run.summary", summary).Failure(err)
			we.Emit()
		}
		return
	}
	for _, run := range running {
		if run.IsUnits() {
			continue // its build and units are given up below
		}
		end.run, end.fence = run.ID, run.Fence()
		d.giveUp(ctx, end)
	}
	for _, unit := range units {
		end.run, end.fence, end.unit = unit.ID, unit.Fence, true
		d.giveUp(ctx, end)
	}
}

// stillValid says whether an end may still be written: valid, if set, under the mutex.
func (d *AgentDispatch) stillValid(valid func() bool) bool {
	if valid == nil {
		return true
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return valid()
}

// runEnd is a run the leader ends without its agent's verdict: the agent's assignment of fence and
// the summary; valid, for a deadline's end, says under the mutex whether the deadline that decided
// it still stands (not superseded, the agent not back, the server not paused: the resume arms the
// deadline again).
type runEnd struct {
	run, agent uuid.UUID
	fence      int64
	summary    string
	valid      func() bool
	// unit is a build's or unit's assignment the record holds, whether the dispatch has it or not.
	unit bool
	// absent is an end decided by the agent's absence (the grace): each attempt holds the agent's
	// lock, which a hello holds through its registration and welcome, so no hello completes
	// between the attempt's check and its write.
	absent bool
}

// takeGiveUp takes a give-up that is through: by the row it wrote, or, where the run or assignment
// had ended or moved meanwhile, by what the record shows of it now. What was written says what it
// is, not what the dispatch still holds: it may have let the unit go while the write was out.
func (d *AgentDispatch) takeGiveUp(ctx context.Context, end runEnd, written writtenEnd, unit bool) {
	switch {
	case written.assignment != nil:
		d.takeEndedUnit(*written.assignment, end)
	case written.run != nil:
		d.learntEnd(end.run, endOfRun(*written.run))
	case unit:
		if assignment := d.recordedAssignment(ctx, end.run); assignment != nil {
			d.takeEndedUnit(*assignment, end)
		}
	default:
		d.markAsRecorded(ctx, end.run)
	}
}

// takeEndedUnit takes a build's or unit's row as the record has it after a give-up, written or
// read back.
func (d *AgentDispatch) takeEndedUnit(ended model.Assignment, end runEnd) {
	d.unitEnded(ended, end.agent, end.fence)
	d.releaseLost(ended) // after the end, which would claim it anew
}

// recordedAssignment reads the assignment id, a failed read tried again; nil where the record has
// none, or the server stops.
func (d *AgentDispatch) recordedAssignment(ctx context.Context, id uuid.UUID) (assignment *model.Assignment) {
	_, _ = retry(ctx, func() error {
		reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
		defer cancel()
		var err error
		assignment, err = d.readAssignment(reading, id)
		return err
	}, finalError)
	return assignment
}

// giveUp finishes the run of the agent's assignment `errored` with its summary, guarded by state,
// agent and fence (B83: never twice), tried again with backoff while the end is still valid. It
// says whether the run is ended: written now, or moot (it ended or moved meanwhile).
func (d *AgentDispatch) giveUp(ctx context.Context, end runEnd) bool {
	run, key, fence, summary := end.run, end.agent, end.fence, end.summary
	we := wideevent.Begin(d.emitter, "run.give_up")
	defer we.Emit()
	we.UUID("run.id", run).UUID("agent.key", key).Int64("run.fence", fence).String("run.summary", summary)
	ctx = wideevent.NewContext(ctx, we)
	errStopped := errors.New("stopped: superseded, paused, or the agent is back")
	_, unit := d.unitAssignment(run)
	unit = unit || end.unit // a build's or unit's: its run runs on
	var written writtenEnd
	attempts, err := retry(ctx, func() error {
		if end.absent {
			unlockKey, err := d.hub.lockKey(ctx, key)
			if err != nil {
				return err
			}
			defer unlockKey()
		}
		if !d.stillValid(end.valid) {
			return errStopped
		}
		writing, release := d.hub.fence(ctx)
		defer release()
		attempt, cancel := context.WithTimeout(writing, d.attemptTimeout)
		defer cancel()
		given := model.GiveUp{Agent: key, Fence: fence, Summary: summary, Seen: model.Stages{Delivered: d.delivered(run)}}
		if unit {
			ended, err := d.giveUpUnit(attempt, run, given, d.decidedOf(nil))
			written.assignment = ended
			return err
		}
		ended, err := d.giveUpOn(attempt, run, given)
		written.run = ended
		return err
	}, func(err error) bool { return finalError(err) || errors.Is(err, errStopped) })
	we.Int("run.give_up_attempts", attempts)
	// Ended or requeued now, or before (a commit whose answer was lost conflicts on the next try):
	// no registration still to come brings this fence back, and a build or unit is settled on its
	// agent and offered again, whether the dispatch had registered it or not.
	if err == nil || errors.Is(err, model.ErrConflict) {
		d.takeGiveUp(ctx, end, written, unit)
	}
	switch {
	case err == nil:
		d.metrics.lost.WithLabelValues(lostReason(summary)).Inc()
		we.Success()
		return true
	case errors.Is(err, model.ErrConflict):
		we.Bool("run.give_up_moot", true).Success() // the run ended or moved meanwhile
		return true
	case errors.Is(err, errStopped):
		we.Bool("run.give_up_stopped", true).Success() // superseded, paused, or the agent is back
		return false
	default:
		we.Failure(err)
		return false
	}
}

// helloActions are what a hello decides about the runs of its agent beside the welcome (B85,
// B86): verdicts to record, runs to give up with their summaries, and the runs no welcome
// delivers.
type helloActions struct {
	verdicts []protocol.Finished
	giveUps  []runEnd
	excluded map[uuid.UUID]bool
	// forgotten is the forget whose session said hello (B85): its give-ups run once.
	forgotten *time.Time
	session   uuid.UUID
}

// reconcileHello decides about the agent's held assignments at its hello (B86), an M3 run's and a
// build's or unit's alike: a held outcome of one is recorded, whatever its session; an `abandoned`
// one is `errored` "lost the agent" (B85); one of another session that the agent neither holds with
// an outcome nor abandoned is `errored` "the agent restarted". The hello of a session an admin
// forgot records nothing: every assignment of the agent is `errored` "lost the agent", and each it
// holds is told to stop (B85).
func reconcileHello(hello model.AgentConnection, held []model.Assignment) helloActions {
	actions := helloActions{excluded: map[uuid.UUID]bool{}, forgotten: hello.Forgotten, session: hello.Session}
	if hello.Forgotten != nil {
		for _, assignment := range held {
			actions.giveUps = append(actions.giveUps, runEnd{run: assignment.ID, fence: assignment.Fence, summary: model.SummaryLostAgent})
			actions.excluded[assignment.ID] = true
		}
		return actions
	}
	for _, assignment := range held {
		id, fence := assignment.ID, assignment.Fence
		holding := slices.IndexFunc(hello.Holding, func(held model.HeldRun) bool { return held.Run == id && held.Fence == fence })
		abandoned := slices.ContainsFunc(hello.Abandoned, func(stopped model.HeldRun) bool { return stopped.Run == id && stopped.Fence == fence })
		switch {
		case holding >= 0 && hello.Holding[holding].Verdict != nil && hello.Holding[holding].ResultsFollow:
			actions.excluded[id] = true // its finished comes again with its results (B123)
		case holding >= 0 && hello.Holding[holding].Verdict != nil:
			actions.verdicts = append(actions.verdicts, finishedOf(id, *hello.Holding[holding].Verdict))
			actions.excluded[id] = true
		case abandoned:
			actions.giveUps = append(actions.giveUps, runEnd{run: id, fence: fence, summary: model.SummaryLostAgent})
			actions.excluded[id] = true
		case assignment.Session != hello.Session:
			actions.giveUps = append(actions.giveUps, runEnd{run: id, fence: fence, summary: model.SummaryAgentRestarted})
			actions.excluded[id] = true
		}
	}
	return actions
}

// heldBy is every assignment the agent holds by the record: its running M3 runs' and its builds'
// and units'.
func heldBy(running []model.Run, units []model.Assignment) []model.Assignment {
	held := make([]model.Assignment, 0, len(running)+len(units))
	for _, run := range running {
		if run.Assignment != nil && !run.IsUnits() { // a units run's build is among units
			held = append(held, *run.Assignment)
		}
	}
	return append(held, units...)
}

// finishedOf is the `finished` a held outcome stands for.
func finishedOf(run uuid.UUID, verdict model.AgentVerdict) protocol.Finished {
	return protocol.Finished{
		Type: protocol.TypeFinished, Assignment: run, Fence: verdict.Fence, Digest: verdict.Digest, LogBytes: verdict.LogBytes, Stages: verdict.AgentStages, Load: verdict.AgentLoad,
		Outcome: protocol.OutcomeOf(verdict.Outcome),
	}
}

// act carries out a hello's decisions once its connection is registered: the verdicts go through
// the register of agentverdict.go, the give-ups are written on their own.
func (d *AgentDispatch) act(key uuid.UUID, generation int64, actions helloActions) {
	d.mutex.Lock()
	if actions.forgotten == nil {
		// The record forgets this session not: an earlier session's reconciliation that failed
		// keeps no later one from work (its own session's next hello reconciles again).
		delete(d.forgetting, key)
	}
	ctx := d.ctx
	d.mutex.Unlock()
	for _, finished := range actions.verdicts {
		d.report(key, generation, finished, nil) // a held outcome with results waits for its finished
	}
	if ctx == nil {
		return
	}
	if actions.forgotten != nil {
		d.forgotten(ctx, key, actions)
		return
	}
	for _, next := range actions.giveUps {
		next.agent = key
		go d.giveUp(ctx, next)
	}
}

// forgottenHello is a forgotten session's hello being reconciled (B85): until its give-ups and the
// end of its forgotten treatment commit, the session takes no assignment and its reports of the
// given-up runs are refused. A newer forgotten hello of the agent supersedes it.
type forgottenHello struct {
	runs map[uuid.UUID]bool
}

// forgotten reconciles a forgotten session's hello once (B85): every running run of the agent is
// given up, then the forget's treatment ends in the record, and only then is the session an
// ordinary one again, which takes assignments. A newer forgotten hello of the agent supersedes
// this one: it stops, and its clear never runs. A give-up that ended neither written nor moot
// leaves the treatment for the next hello, which repeats the reconciliation.
func (d *AgentDispatch) forgotten(ctx context.Context, key uuid.UUID, actions helloActions) {
	pending := &forgottenHello{runs: map[uuid.UUID]bool{}}
	for _, next := range actions.giveUps {
		pending.runs[next.run] = true
	}
	d.mutex.Lock()
	d.forgetting[key] = pending
	d.mutex.Unlock()
	go d.reconcileForgotten(ctx, key, actions, pending)
}

// errSuperseded is a forgotten hello's reconciliation a newer one of the agent replaced.
var errSuperseded = errors.New("a newer forgotten hello supersedes this one")

// stillForgetting says whether pending is still the agent's reconciliation.
func (d *AgentDispatch) stillForgetting(key uuid.UUID, pending *forgottenHello) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.forgetting[key] == pending
}

// reconcileForgotten writes a forgotten hello's give-ups, then the end of its forget's treatment,
// and lets the session take assignments again; it stops when a newer one supersedes it.
func (d *AgentDispatch) reconcileForgotten(ctx context.Context, key uuid.UUID, actions helloActions, pending *forgottenHello) {
	for _, next := range actions.giveUps {
		if !d.stillForgetting(key, pending) {
			return
		}
		next.agent = key
		if !d.giveUp(ctx, next) {
			return // the treatment stays: the next hello reconciles again
		}
	}
	_, err := retry(ctx, func() error {
		if !d.stillForgetting(key, pending) {
			return errSuperseded
		}
		return d.reconciled(ctx, key, actions.session, *actions.forgotten)
	}, func(err error) bool { return finalError(err) || errors.Is(err, errSuperseded) })
	if err != nil {
		if !errors.Is(err, errSuperseded) {
			we := wideevent.Begin(d.emitter, "agent.forgotten_reconcile")
			we.UUID("agent.key", key).Failure(err)
			we.Emit()
		}
		return
	}
	d.mutex.Lock()
	cleared := d.forgetting[key] == pending
	if cleared {
		delete(d.forgetting, key)
	}
	d.mutex.Unlock()
	if cleared {
		d.assign()
	}
}
