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

// KeepOpen keeps a runtime's event stream alive and returns ctx's error when ctx is done. One
// call of stream is one life of the stream, and its result the time it was established, the zero
// time if it never was. Between two lives KeepOpen pauses, and the pause doubles up to reopenCap
// until a life lasts steadyAfter, which brings it back to reopenFirst (RES-003): a proxy that
// drops every stream at once cannot make the agent spin.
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
