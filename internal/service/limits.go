package service

import (
	"context"
	"maps"

	"github.com/google/uuid"
)

// The projects' limits of runs executing at once (B139) as the Agents get them. A raised one must
// not start a part that still waits for a split run which may have been cancelled, so while the
// split runs are not recovered (B138) a limit only goes down.

// projectLimits is what the Dispatcher knows of the limits; a project without an entry has none.
type projectLimits struct {
	given map[uuid.UUID]int // the Agents have
	// The split runs are recovered from a recovery that succeeded until the next pause or the next
	// recovery that fails.
	recovered bool
	period    uint64 // the hold's, when they were
}

// lowerLimits takes of both the smaller limit of each project, none counting as the largest.
func lowerLimits(former, next map[uuid.UUID]int) map[uuid.UUID]int {
	lower := maps.Clone(next)
	if lower == nil {
		lower = map[uuid.UUID]int{}
	}
	for project, limit := range former {
		if other, limited := lower[project]; !limited || limit < other {
			lower[project] = limit
		}
	}
	return lower
}

// recoverWithinLimits reads the limits, recovers the split runs before any part is offered (B138)
// and gives the Agents the limits: what only lowers them at once, what raises them once the
// recovery succeeded. false without the limits: the Agents stay held (B139), and the read is tried
// again. A recovery that failed is tried again too, also one that failed for good.
func (d *Dispatcher) recoverWithinLimits(ctx context.Context) (splitError error, read bool) {
	d.limits.recovered = false // nothing is, until this round's recovery succeeds
	limits, read := d.readLimits(ctx)
	if !read {
		return nil, false
	}
	d.applyLimits(limits)
	period, _ := d.hold.current()
	d.limits.recovered, splitError = d.resumeSplits(ctx)
	d.limits.period = period
	if splitError != nil && ctx.Err() == nil && !transientFailure(splitError) {
		d.retryLater(true)
	}
	d.applyLimits(limits)
	return splitError, true
}

// applyLimits gives the Agents the limits read: as they are while the split runs are recovered,
// else none higher than the one they have. Only the loop's goroutine calls it.
func (d *Dispatcher) applyLimits(read map[uuid.UUID]int) {
	period, _ := d.hold.current()
	given := read
	if !d.limits.recovered || d.limits.period != period {
		given = lowerLimits(d.limits.given, given)
	}
	d.limits.given = given
	d.agents.Limit(given)
}
