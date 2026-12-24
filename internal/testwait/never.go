// Package testwait holds what tests of several packages wait with. It imports no package of the
// server, so that every test can use it, the internal ones too.
package testwait

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Never fails the test once condition holds, looking at once and then every tick for window. It
// looks in the test's own goroutine and returns only behind the last look's answer: testify's
// Never runs each look beside it and leaves the one under way running when window ends, which then
// reads what the test's end took away.
func Never(tb testing.TB, condition func() bool, window, tick time.Duration, msgAndArgs ...any) {
	tb.Helper()
	started := time.Now()
	for look := 1; ; look++ {
		asked := time.Since(started)
		if condition() {
			require.Fail(tb, fmt.Sprintf("held what never should: look %d, begun after %s of %s", look, asked.Round(time.Millisecond), window), msgAndArgs...)
			return
		}
		left := window - time.Since(started)
		if left <= 0 {
			return
		}
		time.Sleep(min(tick, left)) //nolint:forbidigo // the window is what the caller tests
	}
}
