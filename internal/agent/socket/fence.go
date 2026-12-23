package socket

import (
	"sync"
	"time"
)

// fenceClock is the self-fence's clock (B85): it fences once the last frame from the leader is
// after old, and again only after a frame came since. It counts across connections: a dial
// brings no frame, a welcome does.
type fenceClock struct {
	after  time.Duration
	fence  func()
	mutex  sync.Mutex
	timer  *time.Timer
	last   time.Time // the last frame, or the start
	fenced bool
}

func newFenceClock(after time.Duration, fence func()) *fenceClock {
	return &fenceClock{after: after, fence: fence}
}

// bound sets the silence after which the clock fences, from the next frame on.
func (f *fenceClock) bound(after time.Duration) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.after = after
}

// start starts the clock, as if a frame came now: an agent that never reaches a leader fences too.
func (f *fenceClock) start() {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.last = time.Now()
	f.timer = time.AfterFunc(f.after, f.fire)
}

// frame notes a frame from the leader: the clock starts again.
func (f *fenceClock) frame() {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.fenced, f.last = false, time.Now()
	if f.timer != nil {
		f.timer.Reset(f.after)
	}
}

// fire fences once per silence; a timer that fired while a frame reset it finds the silence
// shorter than the bound and leaves it to the reset timer.
func (f *fenceClock) fire() {
	f.mutex.Lock()
	if f.fenced || time.Since(f.last) < f.after {
		f.mutex.Unlock()
		return
	}
	f.fenced = true
	f.mutex.Unlock()
	f.fence()
}

// stop stops the clock.
func (f *fenceClock) stop() {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.timer != nil {
		f.timer.Stop()
	}
}
