package service_test

import (
	"context"
	"sync"
	"time"
)

// stepClock is the time of a catch-up's bounds in a test: it stands still until a step that hangs
// lets it pass, so a loaded host cuts no healthy step and no test waits a bound out.
type stepClock struct {
	mutex sync.Mutex
	now   time.Duration
	open  map[*boundContext]struct{}
}

// boundContext ends with its parent, its cancel or its clock.
type boundContext struct {
	context.Context //nolint:containedctx // it is a context: the parent's values and deadline

	ends time.Duration
	done chan struct{}

	mutex sync.Mutex
	err   error
}

func (b *boundContext) Done() <-chan struct{} { return b.done }

func (b *boundContext) Err() error {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.err
}

func (b *boundContext) end(err error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if b.err == nil {
		b.err = err
		close(b.done)
	}
}

// withTimeout is service.CatchUpOptions.WithTimeout.
func (c *stepClock) withTimeout(parent context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	bounded := &boundContext{Context: parent, ends: c.now + bound, done: make(chan struct{})}
	if c.open == nil {
		c.open = map[*boundContext]struct{}{}
	}
	c.open[bounded] = struct{}{}
	stop := context.AfterFunc(parent, func() { bounded.end(parent.Err()) })
	return bounded, func() {
		stop()
		bounded.end(context.Canceled)
		c.mutex.Lock()
		defer c.mutex.Unlock()
		delete(c.open, bounded)
	}
}

// hang is a step that never answers: the time passes, bound by bound, until its context ends.
func (c *stepClock) hang(ctx context.Context) error {
	for ctx.Err() == nil && c.pass() {
	}
	<-ctx.Done()
	return ctx.Err()
}

// pass goes on to the next bound that ends; false says that none is open.
func (c *stepClock) pass() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	next := time.Duration(-1)
	for bounded := range c.open {
		if bounded.Err() == nil && (next < 0 || bounded.ends < next) {
			next = bounded.ends
		}
	}
	if next < 0 {
		return false
	}
	c.now = next
	for bounded := range c.open {
		if bounded.ends <= next {
			bounded.end(context.DeadlineExceeded)
		}
	}
	return true
}
