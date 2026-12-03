package service

import (
	"context"
	"math/rand/v2"
	"time"
)

// The backoff of the server's own work that must not be given up while the server lives: a
// verdict's write, a sandbox's removal (RES-003).
const (
	retryFirst = time.Second
	retryCap   = 30 * time.Second
)

// retry runs attempt until it succeeds, answers an error done says is final, or ctx ends;
// between attempts it waits an exponential backoff with jitter. It answers the last error and the
// number of attempts.
func retry(ctx context.Context, attempt func() error, done func(err error) bool) (int, error) {
	for attempts := 1; ; attempts++ {
		err := attempt()
		if err == nil || done(err) {
			return attempts, err
		}
		backoff := min(retryFirst<<min(attempts-1, 5), retryCap)
		backoff += rand.N(backoff/5 + 1) //nolint:gosec // G404: jitter needs no cryptographic randomness
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return attempts, err
		case <-timer.C:
		}
	}
}
