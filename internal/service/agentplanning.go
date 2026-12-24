package service

import (
	"context"
	"fmt"
	"time"

	"github.com/govengers/builder/internal/model"
)

// A units run whose planning fails, at its queue or at its build, waits longer before each
// further try, up to planningRetryBound, and after planningPatience it ends errored (B143). The
// times are this leading period's: another starts them anew.
const (
	planningRetryBound = 30 * time.Second
	planningPatience   = 5 * time.Minute
)

// planningTries are a run's failed plannings: since when it fails, and when it may be tried next.
type planningTries struct{ failingSince, notBefore time.Time }

// planningFailedAt notes a failed planning at now: the next try waits as long as the run has been
// failing, at least assignRetry and at most planningRetryBound.
func (p *planningTries) planningFailedAt(now time.Time) {
	if p.failingSince.IsZero() {
		p.failingSince = now
	}
	p.notBefore = now.Add(min(max(now.Sub(p.failingSince), assignRetry), planningRetryBound))
}

// overdue says whether the planning has failed for planningPatience by now.
func (p planningTries) overdue(now time.Time) bool {
	return !p.failingSince.IsZero() && now.Sub(p.failingSince) >= planningPatience
}

// giveUpPlanning ends the run whose planning has failed for planningPatience and answers cause as
// ErrRunEnded, so it waits no more; before that, or while its end cannot be written, cause.
func (d *AgentDispatch) giveUpPlanning(ctx context.Context, waiting waitingRun, period uint64, cause error) error {
	if !d.periodStill(period) || !waiting.overdue(time.Now()) {
		return cause
	}
	bounded, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	if _, err := d.endErrored(bounded, waiting.run, model.SummaryPlanningFailed); err != nil {
		return fmt.Errorf("%w; its end: %w", cause, err)
	}
	return fmt.Errorf("%w: %w", ErrRunEnded, cause)
}

// periodStill says whether no resume took over since period began (B81).
func (d *AgentDispatch) periodStill(period uint64) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.period == period
}
