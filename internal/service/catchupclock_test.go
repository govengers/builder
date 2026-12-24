package service_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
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
	c.goTo(next)
	return true
}

// spend is a step that takes this long.
func (c *stepClock) spend(duration time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.goTo(c.now + duration)
}

// goTo ends the bounds that end by then; the caller holds the mutex.
func (c *stepClock) goTo(then time.Duration) {
	c.now = then
	for bounded := range c.open {
		if bounded.ends <= then {
			bounded.end(context.DeadlineExceeded)
		}
	}
}

// boundsSeen notes how long the steps of a catch-up still have when they reach the record, the
// repository or a source.
type boundsSeen struct {
	mutex sync.Mutex
	left  map[string][]time.Duration
}

func (b *boundsSeen) note(step string, ctx context.Context) { //nolint:revive // the step names what the context is of
	left := time.Duration(-1)
	if ends, bounded := ctx.Deadline(); bounded {
		left = time.Until(ends)
	}
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.left[step] = append(b.left[step], left)
}

type boundedRecord struct {
	*tableRecord
	seen *boundsSeen
}

func (r boundedRecord) PushedPackChunk(ctx context.Context, receive uuid.UUID, number int) ([]byte, error) {
	r.seen.note("replay", ctx)
	return r.tableRecord.PushedPackChunk(ctx, receive, number)
}

type boundedRemote struct {
	*git.Repositories
	seen *boundsSeen
}

func (r boundedRemote) EnsureBaseCommits(ctx context.Context, project uuid.UUID, trees []string) error {
	r.seen.note("pass", ctx)
	return r.Repositories.EnsureBaseCommits(ctx, project, trees)
}

func (r boundedRemote) PushedRefs(ctx context.Context, project, run uuid.UUID) (model.PushedRefs, error) {
	r.seen.note("proof", ctx) // a replay's look too, whose bound is longer
	return r.Repositories.PushedRefs(ctx, project, run)
}

// Without options, as the server makes it, every kind of step has its bound of the real clock.
func TestTheCatchUpsBoundsByDefault(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	kept.loseRepository(t)
	seen := &boundsSeen{left: map[string][]time.Duration{}}
	record := &tableRecord{RunRepository: kept.record, away: kept.pack(t, run.ID).ReceiveID}
	passed := time.Duration(0)
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: boundedRecord{tableRecord: record, seen: seen}, Remote: boundedRemote{Repositories: kept.application.Execution.Remote, seen: seen}, RunService: kept.application.Runs,
		Sources: []func(context.Context, uuid.UUID) error{func(ctx context.Context, _ uuid.UUID) error {
			seen.note("source", ctx)
			return nil
		}},
		Now: func() time.Time { return time.Now().Add(passed) },
	})
	require.NoError(t, err)

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	passed = 11 * time.Minute // the last look, which has a proof's bound
	require.NoError(t, caughtUp.Lead(t.Context()))

	const slow = 10 * time.Second // of a loaded host between the bound and the step
	for step, bound := range map[string]time.Duration{"pass": 2 * time.Minute, "replay": time.Minute, "proof": 30 * time.Second, "source": 30 * time.Second} {
		require.NotEmpty(t, seen.left[step], step)
		least := seen.left[step][0]
		for _, left := range seen.left[step] {
			least = min(least, left)
		}
		require.LessOrEqual(t, least, bound, step)
		require.Greater(t, least, bound-slow, step)
	}
}
