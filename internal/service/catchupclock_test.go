package service_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// stepClock is the time of a server's bounds in a test: it stands still until a step that hangs
// lets it pass, so a loaded host cuts no healthy step and no test waits a bound out. It fails the
// test at every bound that is not the one its step is to have, since a healthy step notices none.
type stepClock struct {
	t *testing.T
	// bounds is what each function that bounds a step is to ask for.
	bounds map[string]time.Duration

	now   atomic.Int64 // how much time has passed; it moves under the mutex
	mutex sync.Mutex
	open  map[*boundContext]struct{}
	turns map[string]int // how often each function asked for a bound
}

// catchUpClock is the clock of a catch-up with these options; it holds each step to the bound they
// name, or to the default, and each call of the repository and the record they name to some bound.
func catchUpClock(t *testing.T, options *service.CatchUpOptions) *stepClock {
	t.Helper()
	pass, replay := cmp.Or(options.PassBound, 2*time.Minute), cmp.Or(options.ReplayBound, time.Minute)
	proof, source := cmp.Or(options.ProofBound, 30*time.Second), cmp.Or(options.SourceBound, 30*time.Second)
	clock := &stepClock{t: t, bounds: map[string]time.Duration{
		"loading": 30 * time.Second, "passes": pass, "pass": pass, "replay": replay, "lastReplay": replay, "ask": source,
		"proveRuns": proof, "bring": proof, "brought": proof, "markHere": proof, "letOutOne": proof, "current": proof,
		"lastHeader": proof, "lastProof": proof, "ownRef": proof, "lose": proof, "end": proof,
	}}
	options.WithTimeout = clock.withTimeout
	allBounded(t, options)
	return clock
}

// boundContext ends with its parent, its cancel or its clock.
type boundContext struct {
	context.Context //nolint:containedctx // it is a context: the parent's values

	clock *stepClock
	step  string // the function that asked for it, for the turn-th time
	turn  int
	place string // and where: file and line
	ends  time.Duration
	done  chan struct{}

	mutex sync.Mutex
	err   error
}

// Deadline is what the bound has left on its clock, from now on: a server that keeps a part of its
// window reads it.
func (b *boundContext) Deadline() (time.Time, bool) {
	deadline := time.Now().Add(b.ends - b.clock.at())
	if above, bounded := b.Context.Deadline(); bounded && above.Before(deadline) {
		return above, true
	}
	return deadline, true
}

// nearestBound is the key under which a context answers the boundContext it is or lies in.
type nearestBound struct{}

// boundOf is the bound that ends ctx, nil when none does. A context detached from its bound
// (context.WithoutCancel) still answers the key, whatever deadline it got since. Only its name
// tells: the contexts' names give the way up to the first that is not the standard library's.
func boundOf(ctx context.Context) *boundContext {
	bound, _ := ctx.Value(nearestBound{}).(*boundContext)
	if bound == nil || strings.Contains(fmt.Sprint(ctx), ".WithoutCancel") {
		return nil
	}
	return bound
}

// String keeps the name of a context to the way up to its nearest bound.
func (b *boundContext) String() string { return "bound" }

func (b *boundContext) Value(key any) any {
	if key == (nearestBound{}) {
		return b
	}
	return b.Context.Value(key)
}

func (b *boundContext) Done() <-chan struct{} { return b.done }

// Err ends the context first where its parent has ended: the parent's end arrives on a goroutine
// of its own, and a step must not see itself alive under it meanwhile.
func (b *boundContext) Err() error {
	if above := endedAbove(b.Context); above != nil {
		b.end(above)
	}
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.err
}

// endedAbove is why ctx has ended, asked of the bound it lies in too, whose end may not have
// arrived at ctx yet.
func endedAbove(ctx context.Context) error {
	if bound := boundOf(ctx); bound != nil {
		if err := bound.Err(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (b *boundContext) end(err error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if b.err == nil {
		b.err = err
		close(b.done)
	}
}

// withTimeout is the WithTimeout of the options of a catch-up or an intake.
func (c *stepClock) withTimeout(parent context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
	step, place := boundedStep()
	if wanted, known := c.bounds[step]; !known || bound != wanted {
		c.t.Errorf("%s bounds its step by %s, want %s (0s: no bound known of it)", step, bound, wanted)
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.open == nil {
		c.open, c.turns = map[*boundContext]struct{}{}, map[string]int{}
	}
	c.turns[step]++
	bounded := &boundContext{Context: parent, clock: c, step: step, turn: c.turns[step], place: place, ends: c.at() + bound, done: make(chan struct{})}
	c.open[bounded] = struct{}{}
	stop := context.AfterFunc(parent, func() { bounded.end(endedAbove(parent)) })
	if bounded.Err() == nil && bound <= 0 {
		bounded.end(context.DeadlineExceeded)
	}
	return bounded, func() {
		stop()
		bounded.end(context.Canceled)
		c.mutex.Lock()
		defer c.mutex.Unlock()
		delete(c.open, bounded)
	}
}

// boundedStep is the name of the server's function that asks for a bound, and the place it does so.
func boundedStep() (name, place string) {
	callers := make([]uintptr, 16)
	frames := runtime.CallersFrames(callers[:runtime.Callers(2, callers)])
	for {
		frame, more := frames.Next()
		if !strings.HasSuffix(frame.File, "_test.go") && strings.Contains(frame.Function, "/internal/service.") {
			return frame.Function[strings.LastIndex(frame.Function, ".")+1:], fmt.Sprintf("%s:%d", filepath.Base(frame.File), frame.Line)
		}
		if !more {
			return "nobody", ""
		}
	}
}

// hang is a step that never answers: the time passes, bound by bound, until one that ctx lies in
// ends. Asked of that bound and not of ctx, which may hear of the end later.
func (c *stepClock) hang(ctx context.Context) error {
	bound := boundOf(ctx)
	within := bound != nil
	for within && bound.Err() == nil {
		within = c.pass()
	}
	if !within && ctx.Err() == nil {
		c.t.Errorf("a step that hangs has no bound that ends it")
		return errors.New("the step hangs without a bound")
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
	c.goTo(c.at() + duration)
}

// at is how much time has passed.
func (c *stepClock) at() time.Duration { return time.Duration(c.now.Load()) }

// goTo ends the bounds that end by then; the caller holds the mutex.
func (c *stepClock) goTo(then time.Duration) {
	c.now.Store(int64(then))
	for bounded := range c.open {
		if bounded.ends <= then {
			bounded.end(context.DeadlineExceeded)
		}
	}
}

func TestTheClockEndsWhatLiesInABoundThatEnded(t *testing.T) {
	t.Parallel()
	clock := &stepClock{t: t, bounds: map[string]time.Duration{"nobody": time.Second}}
	outer, cancel := clock.withTimeout(t.Context(), time.Second)
	defer cancel()
	between, cancelBetween := context.WithCancel(outer)
	defer cancelBetween()
	inner, cancelInner := clock.withTimeout(between, time.Second)
	defer cancelInner()
	clock.spend(500 * time.Millisecond)
	require.NoError(t, inner.Err())

	require.ErrorIs(t, clock.hang(between), context.DeadlineExceeded)

	require.Equal(t, time.Second, clock.at(), "no further than the bound")
	require.ErrorIs(t, inner.Err(), context.DeadlineExceeded)
	late, cancelLate := clock.withTimeout(between, time.Second)
	defer cancelLate()
	require.ErrorIs(t, late.Err(), context.DeadlineExceeded, "made under an ended bound")
	select {
	case <-late.Done():
	default:
		require.Fail(t, "made under an ended bound and not done")
	}
}

// The server keeps a part of a window by its deadline, and gives what outlasts a window one of its own.
func TestTheClocksBoundsHaveADeadlineAndLetGo(t *testing.T) {
	t.Parallel()
	clock := &stepClock{t: t, bounds: map[string]time.Duration{"nobody": time.Hour}}
	bounded, cancel := clock.withTimeout(t.Context(), time.Hour)
	defer cancel()
	clock.spend(20 * time.Minute)
	deadline, has := bounded.Deadline()
	require.True(t, has)
	require.WithinDuration(t, time.Now().Add(40*time.Minute), deadline, time.Minute)
	shorter, cancelShorter := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancelShorter()
	within, cancelWithin := clock.withTimeout(shorter, time.Hour)
	defer cancelWithin()
	above, _ := shorter.Deadline()
	deadline, _ = within.Deadline()
	require.Equal(t, above, deadline, "the one above comes first")

	clock.spend(40 * time.Minute)

	require.ErrorIs(t, bounded.Err(), context.DeadlineExceeded)
	detached := context.WithoutCancel(bounded)
	cancellable, cancelIt := context.WithCancel(detached)
	defer cancelIt()
	limited, cancelLimited := context.WithTimeout(detached, 10*time.Minute)
	defer cancelLimited()
	for name, parent := range map[string]context.Context{
		"detached": detached, "detached, with a cancel": cancellable, "detached, with a time of its own": limited,
	} {
		own, cancelOwn := clock.withTimeout(parent, time.Hour)
		require.NoError(t, own.Err(), name)
		cancelOwn()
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
	ends, bounded := database.BoundOf(ctx) // the catch-up's steps, which carry no deadline
	if !bounded {
		ends, bounded = ctx.Deadline() // the intake's
	}
	if bounded {
		left = time.Until(ends)
	}
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.left[step] = append(b.left[step], left)
}

// require holds the least that each step had left to its bound, less what a loaded host takes
// between the two.
func (b *boundsSeen) require(t *testing.T, bounds map[string]time.Duration) {
	t.Helper()
	const slow = 10 * time.Second
	b.mutex.Lock()
	defer b.mutex.Unlock()
	for step, bound := range bounds {
		require.NotEmpty(t, b.left[step], step)
		least := slices.Min(b.left[step])
		require.LessOrEqual(t, least, bound, step)
		require.Greater(t, least, bound-slow, step)
	}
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

func (r boundedRemote) Ensure(ctx context.Context, project uuid.UUID) error {
	r.seen.note("pass", ctx) // the first thing a pass asks of the repository
	return r.Repositories.Ensure(ctx, project)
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

	seen.require(t, map[string]time.Duration{"pass": 2 * time.Minute, "replay": time.Minute, "proof": 30 * time.Second, "source": 30 * time.Second})
}
