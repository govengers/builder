package service

import (
	"sync"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// The Agents give no slot away until the queue the record holds is theirs, with the limits
// (B139): from a start, and from every pause, they are held, and the first resynchronisation that
// reads the limits and the open runs releases them once its queued runs have reached them. So the
// turns are taken among all of them, not in the order they arrive.

// hold is that state of the Dispatcher. Its mutex orders holding against releasing the Agents;
// nothing takes the Dispatcher's mutex before it.
type hold struct {
	mutex sync.Mutex
	// leading says the dispatcher reconciled and does not pause; period counts the pauses, so a
	// release meant for an earlier one releases nothing.
	leading bool
	period  uint64
}

// offering is a queued run on its way to the Agents, or, without a run, the mark behind the runs
// a resynchronisation read: the Agents are released when it arrives.
type offering struct {
	run     model.Run
	release *uint64 // the period the mark belongs to, nil for a run
}

// lead notes that the dispatcher reconciled and dispatches.
func (h *hold) lead() {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.leading = true
}

// pause holds the Agents until a later resynchronisation releases them.
func (h *hold) pause(agents Agents) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.leading = false
	h.period++
	agents.Pause(true)
	agents.Hold(true)
}

// current answers the period, and whether a resynchronisation now may release the Agents.
func (h *hold) current() (period uint64, leading bool) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.period, h.leading
}

// release lets the Agents give their slots away, unless a pause came since the period.
func (h *hold) release(agents Agents, period uint64) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	if h.leading && h.period == period {
		agents.Hold(false)
	}
}

// releaseBehind puts the mark behind the queued runs read so far: it takes its place in the
// lookups' order after the youngest of them, so it reaches drainOffers when they all have.
func (d *Dispatcher) releaseBehind(read []model.Run) {
	period, leading := d.hold.current()
	if !leading {
		return
	}
	mark := &lookup{started: true, done: true, release: &period, run: model.Run{ID: uuid.Max}}
	for _, run := range read {
		if run.State == model.RunStateQueued && queuedAt(run).After(queuedAt(mark.run)) {
			queued := queuedAt(run)
			mark.run.QueuedAt = &queued
		}
	}
	d.mutex.Lock()
	d.insertLookup(mark)
	d.releaseLookups()
	d.mutex.Unlock()
	d.drainOffers()
}
