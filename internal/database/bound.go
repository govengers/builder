package database

import (
	"context"
	"sync"
	"time"
)

// BoundContext is ctx ended after bound, for work that commits: its statements are cut at bound,
// and a commit that began keeps CommitTimeout. context.WithTimeout cannot do that, since
// CommitContext takes a deadline for the commit's own, so a commit that began late in the bound
// got less time and a slow database left its outcome unknown. The context therefore answers no
// deadline, not even one of ctx, although ctx's end still ends it. Its Err is
// context.DeadlineExceeded once bound has passed, as whoever tells a cut from a stop expects, and
// ctx's Err when ctx ended first. Every bound above work that commits has to be of this kind: one
// with a deadline below it cuts the commit again.
func BoundContext(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
	cut := time.Now().Add(bound)
	if above, bounded := BoundOf(ctx); bounded && above.Before(cut) {
		cut = above
	}
	created := &boundContext{parent: ctx, cut: cut, done: make(chan struct{})}
	unfollow := context.AfterFunc(ctx, func() { created.end(ctx.Err(), false) })
	timer := time.AfterFunc(bound, func() { created.end(context.DeadlineExceeded, true) })
	_ = created.Err() // a ctx that has ended already ends this one before anyone asks
	return created, func() {
		timer.Stop()
		unfollow()
		created.end(context.Canceled, true)
	}
}

// BoundOf is when BoundContext cuts ctx, and whether one of its contexts lies above ctx.
func BoundOf(ctx context.Context) (time.Time, bool) {
	cut, bounded := ctx.Value(boundKey{}).(time.Time)
	return cut, bounded
}

type boundKey struct{}

// boundContext is a context of its own, with its own done channel: the standard library then asks
// its Err for the children made of it, which a wrapped cancel context would not.
type boundContext struct {
	parent context.Context //nolint:containedctx // it is a context
	cut    time.Time
	done   chan struct{}

	mutex sync.Mutex
	err   error
	own   bool // ended by its bound or its cancel, not by its parent
}

func (c *boundContext) Deadline() (time.Time, bool) { return time.Time{}, false }

func (c *boundContext) Done() <-chan struct{} { return c.done }

// Err is the parent's as soon as the parent has one: the following of its end runs a moment later.
func (c *boundContext) Err() error {
	if err := c.parent.Err(); err != nil {
		c.end(err, false)
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.err
}

// Value is the parent's. Once this context ended by itself, the parent's cancel cause is hidden:
// context.Cause would else answer what ended the parent later for what ended this one.
func (c *boundContext) Value(key any) any {
	if key == (boundKey{}) {
		return c.cut
	}
	c.mutex.Lock()
	own := c.own
	c.mutex.Unlock()
	if own {
		return context.WithoutCancel(c.parent).Value(key)
	}
	return c.parent.Value(key)
}

// end ends the context once; a later end changes nothing.
func (c *boundContext) end(err error, own bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.err != nil {
		return
	}
	c.err, c.own = err, own
	close(c.done)
}
