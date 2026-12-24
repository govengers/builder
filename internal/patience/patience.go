// Package patience decides whether an attempt that failed is worth another one, and after which
// wait. One Budget knows when there was last progress and decides alone.
package patience

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"
)

// Limits bound a Budget. Zero values take the defaults.
type Limits struct {
	// Patience is how long attempts go on without progress, whatever they answer (default 5 min).
	Patience time.Duration
	// MaximumAttempts bounds the answered attempts without progress (default 6); attempts the
	// server did not answer are bounded by Patience alone.
	MaximumAttempts int
	// InitialBackoff is the first wait (default 200 ms); it doubles up to MaximumBackoff
	// (default 5 s).
	InitialBackoff time.Duration
	MaximumBackoff time.Duration
}

const (
	// longer than a database takes to choose a new primary after its disk hangs (B72)
	defaultPatience        = 5 * time.Minute
	defaultMaximumAttempts = 6
	defaultInitialBackoff  = 200 * time.Millisecond
	defaultMaximumBackoff  = 5 * time.Second
)

// WithDefaults answers the limits with every zero value replaced.
func (l Limits) WithDefaults() Limits {
	if l.Patience <= 0 {
		l.Patience = defaultPatience
	}
	if l.MaximumAttempts <= 0 {
		l.MaximumAttempts = defaultMaximumAttempts
	}
	if l.InitialBackoff <= 0 {
		l.InitialBackoff = defaultInitialBackoff
	}
	if l.MaximumBackoff <= 0 {
		l.MaximumBackoff = defaultMaximumBackoff
	}
	return l
}

// Failure is one failed attempt.
type Failure struct {
	// Since is since when nothing was heard from the server: the start of an attempt that never
	// got through, the end of one that did.
	Since time.Time
	// Unanswered is an attempt the server did not answer: no connection, or a proxy's answer for
	// a server that is not there.
	Unanswered bool
	// Progressed is an attempt that got somewhere before it failed: what came before it no longer
	// counts.
	Progressed bool
	// RetryAfter is the least wait the server asked for.
	RetryAfter time.Duration
	// Cause is why the attempt failed.
	Cause error
	// Cut is an attempt that ended because the patience did (see Bound): its Cause says nothing
	// about the server.
	Cut bool
}

// SpentError is a budget with no further attempt. Cause is why the last attempt that says
// something about the server failed.
type SpentError struct {
	reason string
	Cause  error
}

func (e *SpentError) Error() string { return e.reason }

// Budget is where a row of attempts stands.
type Budget struct {
	limits   Limits
	stalled  time.Time // since when there is no progress; zero before the first failure
	answered int       // answered attempts without progress
	waits    int       // waits since the last progress
	cause    error     // of the last attempt that was not cut
}

// New answers a Budget with nothing spent.
func New(limits Limits) *Budget {
	return &Budget{limits: limits.WithDefaults()}
}

// Next is how long to wait before the attempt after failure, which Await does, or a *SpentError
// when there is none.
func (b *Budget) Next(failure Failure) (time.Duration, error) {
	switch {
	case failure.Progressed:
		b.stalled, b.answered, b.waits = failure.Since, 0, 0
	case b.stalled.IsZero():
		b.stalled = failure.Since
	}
	if !failure.Cut || b.cause == nil {
		b.cause = failure.Cause
	}
	left := time.Until(b.stalled.Add(b.limits.Patience))
	if left <= 0 {
		return 0, b.outOfTime()
	}
	if !failure.Progressed && !failure.Unanswered {
		b.answered++
		if b.answered >= b.limits.MaximumAttempts {
			return 0, &SpentError{reason: fmt.Sprintf("gave up after %d attempts", b.answered), Cause: b.cause}
		}
	}
	b.waits++
	asked := min(failure.RetryAfter, left) // before the jitter, which the longest waits would overflow
	if asked > 0 {
		asked += jitter(asked) // above what was asked, so that callers told the same wait spread
	}
	return min(max(b.backoff(b.waits), asked), left), nil
}

// Await waits wait, as Next answered it. It answers ctx's error if that ends first, and a
// *SpentError if no time is left for an attempt afterwards: none begins without.
func (b *Budget) Await(ctx context.Context, wait time.Duration) error {
	if err := Pause(ctx, wait); err != nil {
		return err
	}
	if b.Over() {
		return b.outOfTime()
	}
	return nil
}

func (b *Budget) outOfTime() *SpentError {
	return &SpentError{reason: fmt.Sprintf("no progress from the server for %s", b.limits.Patience), Cause: b.cause}
}

// Deadline is when the patience ends; zero before the first failure.
func (b *Budget) Deadline() time.Time {
	if b.stalled.IsZero() {
		return time.Time{}
	}
	return b.stalled.Add(b.limits.Patience)
}

// Over says whether the patience has ended, which is what ends an attempt's Bound.
func (b *Budget) Over() bool {
	return !b.stalled.IsZero() && !time.Now().Before(b.Deadline())
}

// Bound ends ctx when the patience does, so that no attempt outlasts it; before the first
// failure it is ctx itself.
func (b *Budget) Bound(ctx context.Context) (context.Context, context.CancelFunc) {
	if b.stalled.IsZero() {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, b.Deadline())
}

// backoff is the wait that follows waits-1 others: it doubles from InitialBackoff up to
// MaximumBackoff, with jitter.
func (b *Budget) backoff(waits int) time.Duration {
	backoff := b.limits.MaximumBackoff
	if shift := waits - 1; shift < 30 {
		backoff = min(b.limits.InitialBackoff<<shift, b.limits.MaximumBackoff)
	}
	return backoff + jitter(backoff)
}

// jitter is up to a fifth of wait.
func jitter(wait time.Duration) time.Duration {
	return rand.N(wait/5 + 1) //nolint:gosec // G404: jitter needs no cryptographic randomness
}

// Pause waits wait, or until ctx ends.
func Pause(ctx context.Context, wait time.Duration) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
