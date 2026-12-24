package service

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
)

// A run that follows others goes only to an agent that says it can take their files (B168): an
// agent from before drops them without a word and could report it green. The route only passes such
// an agent over, so the run stays queued. Its end is a pass of its own, which needs no free slot and
// no turn: while some connected agent takes the run's project and none of those can take the run, it
// waits imageWait, as for an image no agent holds, and then ends errored with that reason. With no
// agent for the project at all it stays queued, as every run does.

// strandedPass is how often the queued runs are looked at for that end.
const strandedPass = time.Second

// canTake says whether the agent's connection can be given the run. What a session said holds for
// the redelivery of what it was given: a session is one process of one release.
func (a *dispatchedAgent) canTake(run *waitingRun) bool { return a.partFiles || !run.follows }

// A run that left an agent (agentmove.go) ends the same way once no other connected agent is
// there for it, with no agent at all too: it must not wait for the one it left.

// stranded says whether only agents that cannot take run are there for it; the caller holds the
// mutex.
func (d *AgentDispatch) stranded(run *waitingRun) bool {
	if run.moved != nil && !d.anotherStays(run) {
		return true
	}
	others := false
	for _, agent := range d.agents {
		if !run.follows || !agent.takesProject(run.projectName) {
			continue
		}
		if agent.canTake(run) {
			return false
		}
		others = true
	}
	return others
}

// anotherStays says whether a connected agent the run did not leave takes its project and can take
// it, once it has room or a free slot.
func (d *AgentDispatch) anotherStays(run *waitingRun) bool {
	for _, agent := range d.agents {
		if !run.left(agent.key) && agent.willWorkOn(run.projectName) && agent.canTake(run) {
			return true
		}
	}
	return false
}

// strandedSummary is the end of a run stranded too long.
func (w *waitingRun) strandedSummary() string {
	if w.moved == nil {
		return model.SummaryNoAgentTakesFiles
	}
	return model.BothReasons(model.SummaryNoOtherAgent, *w.moved)
}

// watchStranded passes over the queued runs until ctx ends.
func (d *AgentDispatch) watchStranded(ctx context.Context) {
	ticker := time.NewTicker(strandedPass)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.pass(ctx)
		}
	}
}

// pass is one pass whose panic is reported and ends it alone.
func (d *AgentDispatch) pass(ctx context.Context) {
	defer func() {
		if recovered := recover(); recovered != nil { // CON-001
			we := wideevent.Begin(d.emitter, "run.stranded_pass")
			we.Failure(fmt.Errorf("panic: %v\n%s", recovered, debug.Stack()))
			we.Emit()
		}
	}()
	d.mutex.Lock()
	if d.ctx != nil {
		ctx = d.leadingContext() // a pass a pause overtakes writes no more (B162)
	}
	d.mutex.Unlock()
	d.endStrandedRuns(ctx)
}

// endStrandedRuns notes since when each queued run is stranded and ends those that were for longer
// than imageWait, one after the other. One whose end cannot be written is the next pass's.
func (d *AgentDispatch) endStrandedRuns(ctx context.Context) {
	for _, id := range d.overdueStranded() {
		d.endStranded(ctx, id)
	}
}

// overdueStranded are the queued runs stranded for too long.
func (d *AgentDispatch) overdueStranded() (overdue []uuid.UUID) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if !d.serving() {
		return nil
	}
	for position := range d.queue.waiting {
		if run := &d.queue.waiting[position]; d.strandedTooLong(run) {
			overdue = append(overdue, run.run)
		}
	}
	return overdue
}

// stillOverdue says whether the run of that id is still queued and stranded for too long, and with
// what it ends then.
func (d *AgentDispatch) stillOverdue(id uuid.UUID) (summary string, overdue bool) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for position := range d.queue.waiting {
		if run := &d.queue.waiting[position]; run.run == id {
			return run.strandedSummary(), d.serving() && d.strandedTooLong(run)
		}
	}
	return "", false
}

// unstrand starts anew the wait of the queued runs an agent that just connected can take: a pass
// need not see it. The caller holds the mutex.
func (d *AgentDispatch) unstrand(agent *dispatchedAgent) {
	for position := range d.queue.waiting {
		if run := &d.queue.waiting[position]; agent.takesProject(run.projectName) && agent.canTake(run) && !run.left(agent.key) {
			run.strandedSince = time.Time{}
		}
	}
}

// strandedTooLong notes on run since when it is stranded and says whether that is imageWait ago;
// the caller holds the mutex.
func (d *AgentDispatch) strandedTooLong(run *waitingRun) bool {
	if !d.stranded(run) {
		run.strandedSince = time.Time{}
		return false
	}
	if run.strandedSince.IsZero() {
		run.strandedSince = time.Now()
	}
	return time.Since(run.strandedSince) >= d.imageWait
}

// endStranded ends one stranded run errored, if it still is one once this leader's fence is taken.
// It stays queued until its end is written: an agent that can take it may get it meanwhile, and of
// the two writes the record takes one.
func (d *AgentDispatch) endStranded(ctx context.Context, id uuid.UUID) {
	writing, release := d.hub.fence(ctx)
	defer release()
	summary, overdue := d.stillOverdue(id)
	if !overdue {
		return
	}
	we := wideevent.Begin(d.emitter, "run.stranded")
	defer we.Emit()
	we.UUID("run.id", id)
	bounded, cancel := context.WithTimeout(writing, d.attemptTimeout)
	defer cancel()
	if _, err := d.endErrored(bounded, id, summary); err != nil && !errors.Is(err, model.ErrConflict) && !errors.Is(err, model.ErrNotFound) {
		we.Failure(err)
		return
	}
	d.mutex.Lock()
	d.queue.remove(id) // ended, or moved already
	d.mutex.Unlock()
	we.Success()
}
