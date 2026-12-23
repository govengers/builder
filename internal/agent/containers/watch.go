package containers

import (
	"context"
	"math/rand/v2"
	"time"
)

// The bounds of an event stream's reopening (RES-003).
const (
	// reopenFirst and reopenCap bound the wait before the stream opens again; a stream that ran
	// for steadyAfter resets it, a shorter one backs off like a failed opening.
	reopenFirst = 100 * time.Millisecond
	reopenCap   = 5 * time.Second
	steadyAfter = 30 * time.Second
)

// KeepOpen runs a runtime's event stream again and again until ctx ends, whose error it answers.
// stream opens it once and reads until it ends; it answers when it opened, zero when it did not.
// A stream that ends is opened again after a wait that doubles from reopenFirst to reopenCap,
// reset only by a stream that ran for steadyAfter (RES-003), so a daemon or proxy that ends every
// stream at once is no hot loop.
func KeepOpen(ctx context.Context, metrics *Metrics, stream func(ctx context.Context) (openedAt time.Time)) error {
	wait := reopenFirst
	for {
		openedAt := stream(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		steady := !openedAt.IsZero() && time.Since(openedAt) >= steadyAfter
		if !openedAt.IsZero() {
			metrics.Restarts.Inc()
		}
		if steady {
			wait = reopenFirst
		}
		timer := time.NewTimer(wait + rand.N(wait/5+1)) //nolint:gosec // G404: jitter needs no cryptographic randomness
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if !steady {
			wait = min(2*wait, reopenCap)
		}
	}
}
