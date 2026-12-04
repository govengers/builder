package service

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// Admit holds the admission of a run's pushes, as a push does, for tests outside the package.
func (s *IntakeService) Admit(ctx context.Context, run uuid.UUID) (func(), error) {
	return s.admit(ctx, run, true)
}

// Offer hands a run to the dispatcher's scheduler as a queued run's change does, for tests
// outside the package.
func (d *Dispatcher) Offer(run uuid.UUID) {
	d.scheduler.Offer(run, time.Now())
}

// TakeSlot takes the run's slot as a start does, before the loop that takes starts looked at it.
func (d *Dispatcher) TakeSlot(run uuid.UUID) {
	d.scheduler.Reserve(run)
}

// TurnAway runs the turn-away of a run whose leftover was held when its start came.
func (d *Dispatcher) TurnAway(ctx context.Context, run uuid.UUID) {
	d.turnAway(ctx, run)
}

// OfferQueued offers a queued run as its change does: its lookup of an answer first.
func (d *Dispatcher) OfferQueued(ctx context.Context, run model.Run) {
	d.offer(ctx, run)
}

// LookupOf says whether the run's lookup waits in the order and whether it began.
func (d *Dispatcher) LookupOf(run uuid.UUID) (waiting, started bool) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	pending, waiting := d.lookups[run]
	return waiting, waiting && pending.started
}

// CountsAtOnce is the bound of the counts of trees at once (B92).
const CountsAtOnce = countsAtOnce

// Counts answers how many runs execute and how many wait for a slot.
func (d *Dispatcher) Counts() (executing, waiting int) {
	return d.scheduler.Counts()
}

// KeepUnread bounds the runs kept for another read; set it before Run.
func (d *Dispatcher) KeepUnread(runs int) {
	d.maximumUnread = runs
}

// OnSync calls hook with the run directory of every saved outcome the service syncs, before it
// syncs it. Set it before the service executes.
func (s *ExecutionService) OnSync(hook func(directory string)) {
	s.syncOutcome = func(directory string) error {
		hook(directory)
		return syncOutcome(directory)
	}
}

// Finish records the outcome of a run as an execution that decided it does.
func (s *ExecutionService) Finish(ctx, server context.Context, run *model.Run, outcome model.Outcome) string {
	return s.finish(ctx, server, run, nil, ending{outcome: outcome, started: true})
}

// FinishRecovered writes a verdict a stopped server left to the record, as the startup does.
func (d *Dispatcher) FinishRecovered(ctx context.Context, run uuid.UUID, outcome model.Outcome) error {
	return d.finishRecovered(ctx, ctx, run, outcome)
}

// Stop stops what the dispatcher started and waits for it, as the end of Run does.
func (d *Dispatcher) Stop() {
	d.stop()
}

// CountWaiters is how many callers wait for the count of tree under way.
func (s *RunService) CountWaiters(project uuid.UUID, tree string) int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if current, found := s.flights[flightKey{project: project, tree: tree}]; found {
		return current.waiters
	}
	return 0
}

// KeepForCount keeps a landed push whose count found no free count, as its push's answer does.
func (s *IntakeService) KeepForCount(ctx context.Context, push Push) error {
	return s.keepForCount(ctx, push)
}

// WaitingCounts is how many landed pushes wait for a free count.
func (s *IntakeService) WaitingCounts() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.waitingCounts)
}
