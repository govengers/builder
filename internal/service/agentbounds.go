package service

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// The bounds of a leader with standbys (B85): from when its graces count, and the promised grace,
// the largest one any agent's fence was told from since no agent held work.

// GracePromises keeps the promised grace in the record. A leader raises it before it tells a fence
// of a larger one; it falls only at an acquisition that finds no unfinished assignment.
type GracePromises interface {
	// PromisedGrace reads it, 0 none.
	PromisedGrace(ctx context.Context) (time.Duration, error)
	// RaisePromisedGrace keeps the larger of the kept one and grace.
	RaisePromisedGrace(ctx context.Context, grace time.Duration) error
	// SetPromisedGrace keeps grace, 0 none.
	SetPromisedGrace(ctx context.Context, grace time.Duration) error
}

// advertised is the grace this leader's welcomes tell a fence from, 0 without standbys: they tell
// none.
func (d *AgentDispatch) advertised() time.Duration {
	if !d.hub.Standbys() {
		return 0
	}
	return d.hub.Grace()
}

// promisedGrace reads the record's promised grace, 0 where none is kept.
func (d *AgentDispatch) promisedGrace(ctx context.Context) (time.Duration, error) {
	if d.promises == nil {
		return 0, nil
	}
	return d.promises.PromisedGrace(ctx)
}

// promiseGrace writes this leader's grace to the record before a welcome tells a fence of it, once
// while the record holds it. The caller holds no mutex.
func (d *AgentDispatch) promiseGrace(ctx context.Context) error {
	if d.promises == nil {
		return nil
	}
	d.mutex.Lock()
	grace, promised := d.advertised(), d.promised
	d.mutex.Unlock()
	if grace <= promised {
		return nil
	}
	writing, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	if err := d.promises.RaisePromisedGrace(writing, grace); err != nil {
		return err
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.promised = max(d.promised, grace)
	return nil
}

// assigned says whether the record holds an unfinished assignment. A units run keeps its agent
// between its assignments, which are among units.
func (r dispatchRecord) assigned() bool {
	return len(r.units) > 0 || slices.ContainsFunc(r.running, func(run model.Run) bool { return run.AgentID != nil && !run.IsUnits() })
}

// lowerPromise lets the promised grace fall to this leader's own, for an acquisition that found no
// unfinished assignment: nobody runs anything, and whoever is assigned to next was welcomed with
// this leader's fence on the same connection. It answers the promise that now stands; a write that
// fails leaves the larger one, which only makes the graces longer.
func (d *AgentDispatch) lowerPromise(ctx context.Context, promised time.Duration) (time.Duration, error) {
	own := d.advertised()
	if d.promises == nil || promised <= own {
		return promised, nil
	}
	writing, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	if err := d.promises.SetPromisedGrace(writing, own); err != nil {
		return promised, fmt.Errorf("lower the promised grace: %w", err)
	}
	return own, nil
}

// acquired notes a leadership taken or resumed, from which the graces count, with the promised
// grace that stands. The caller holds the mutex.
func (d *AgentDispatch) acquired(promised time.Duration) {
	d.acquisition = time.Now()
	if d.acquisitionTime != nil {
		d.acquisition = d.acquisitionTime()
	}
	d.promised = promised
}

// grace is the grace the leader gives work away after: its own, or the promised one while that is
// larger, since an agent may fence by it.
func (d *AgentDispatch) grace() time.Duration {
	return max(d.hub.Grace(), d.promised)
}

// acquisitionEnd is the earliest end of a grace after this acquisition: the grace and
// formerLeaderReach after it, zero where no former leader had standbys and this one has none. The
// caller holds the mutex.
func (d *AgentDispatch) acquisitionEnd() time.Time {
	if d.acquisition.IsZero() || (!d.hub.Standbys() && d.promised == 0) {
		return time.Time{}
	}
	return d.acquisition.Add(d.grace() + formerLeaderReach)
}

// armGrace arms the agent's grace from now, the end of its connection (B85), and not to end before
// the acquisition's own bound. The caller holds the mutex.
func (d *AgentDispatch) armGrace(key uuid.UUID) {
	delay := d.grace()
	if end := d.acquisitionEnd(); !end.IsZero() {
		delay = max(delay, time.Until(end))
	}
	d.armGraceIn(key, delay)
}

// armAcquiredGrace arms the grace of an agent the record shows with work and without a connection,
// at the acquisition (B85): with standbys, or after a leader that had them, it ends at the
// acquisition's bound however long the record took to read. The caller holds the mutex.
func (d *AgentDispatch) armAcquiredGrace(key uuid.UUID) {
	end := d.acquisitionEnd()
	if end.IsZero() {
		d.armGraceIn(key, d.grace())
		return
	}
	d.armGraceIn(key, max(time.Until(end), 0))
}
