package leadership

import (
	"sync"
	"time"
)

// pace is how the database answers this process's reports (B162, B164): a standby ends a leader
// only while its own database was fast, and a server that reports nothing could not take over.
type pace struct {
	fast time.Duration // a report committed within it is a fast one

	mutex     sync.Mutex
	underway  time.Time // when the report under way began, zero with none
	committed time.Time // when the last report was committed
	quick     time.Time // when the last fast report was committed
	disturbed time.Time // when the database was last seen slow or failing
}

// begin notes a report under way.
func (p *pace) begin() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.underway = time.Now()
}

// answered notes the end of the report under way.
func (p *pace) answered(err error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	now := time.Now()
	took := now.Sub(p.underway)
	p.underway = time.Time{}
	if err == nil {
		p.committed = now
	}
	if err == nil && took < p.fast {
		p.quick = now
		return
	}
	p.disturbed = now
}

// fastFrom answers since when the database was fast without a break, not before first, and whether
// a report proves it. A report that is overdue now counts as a slow one already.
func (p *pace) fastFrom(first time.Time) (time.Time, bool) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if !p.underway.IsZero() && time.Since(p.underway) >= p.fast {
		p.disturbed = time.Now()
		return time.Time{}, false
	}
	from := first
	if p.disturbed.After(from) {
		from = p.disturbed
	}
	return from, p.quick.After(from)
}

// committedWithin says whether a report was committed within bound.
func (p *pace) committedWithin(bound time.Duration) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return !p.committed.IsZero() && time.Since(p.committed) < bound
}
