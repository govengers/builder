package testwait_test

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testwait"
)

// recorded is a test that keeps its failure instead of failing.
type recorded struct {
	testing.TB
	failure string
}

func (*recorded) Helper() {}

func (r *recorded) Errorf(format string, arguments ...any) {
	r.failure += fmt.Sprintf(format, arguments...)
}

func (*recorded) FailNow() { runtime.Goexit() }

// run answers what Never failed with, nothing where it passed.
func run(t *testing.T, condition func() bool, window time.Duration) string {
	t.Helper()
	test, done := &recorded{TB: t}, make(chan struct{})
	go func() {
		defer close(done)
		testwait.Never(test, condition, window, time.Millisecond, "a %s", "reason")
	}()
	<-done
	return test.failure
}

func TestNeverLooksForTheWholeWindow(t *testing.T) {
	t.Parallel()
	looks := 0
	started := time.Now()

	failure := run(t, func() bool { looks++; return false }, 50*time.Millisecond)

	require.Empty(t, failure)
	require.GreaterOrEqual(t, time.Since(started), 50*time.Millisecond)
	require.Greater(t, looks, 1)
}

func TestNeverFailsOnceItsConditionHolds(t *testing.T) {
	t.Parallel()
	looks := 0

	failure := run(t, func() bool { looks++; return looks == 3 }, time.Minute)

	require.Contains(t, failure, "look 3")
	require.Contains(t, failure, "a reason")
	require.Equal(t, 3, looks)
}

// A look that takes longer than the window is waited for, and what it answers counts.
func TestNoLookOfNeverOutlivesIt(t *testing.T) {
	t.Parallel()
	for name, holds := range map[string]bool{"not holding": false, "holding": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var running atomic.Int32

			failure := run(t, func() bool {
				running.Add(1)
				defer running.Add(-1)
				time.Sleep(50 * time.Millisecond) //nolint:forbidigo // a look slower than the window
				return holds
			}, 10*time.Millisecond)

			require.Zero(t, running.Load())
			require.Equal(t, holds, failure != "", failure)
		})
	}
}
