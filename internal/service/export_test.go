package service

import (
	"context"
	"time"

	"github.com/google/uuid"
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

// WalksAtOnce is the bound of the walks of runs with ref at once (B92).
const WalksAtOnce = walksAtOnce
