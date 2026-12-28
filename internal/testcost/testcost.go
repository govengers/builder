// Package testcost holds what tests prove the growth of a cost with. It imports no package of
// the server, so that every test can use it, the internal ones too.
package testcost

import (
	"math"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Fastest runs the two in turns, rounds times, and returns the least time each took, so that a
// test can bound the one by the other. Only a clock sees work that allocates nothing, so it is
// the process's CPU time, which a busy host does not run up; and what such a host does slow, it
// slows alike in two that take about equally long. The caller is no parallel test: the time is
// the whole process's.
func Fastest(tb testing.TB, rounds int, first, second func()) (fastestFirst, fastestSecond time.Duration) {
	tb.Helper()
	fastestFirst, fastestSecond = math.MaxInt64, math.MaxInt64
	for range rounds {
		fastestFirst, fastestSecond = min(fastestFirst, took(tb, first)), min(fastestSecond, took(tb, second))
	}
	return fastestFirst, fastestSecond
}

// took is the CPU time one run of work takes.
func took(tb testing.TB, work func()) time.Duration {
	tb.Helper()
	runtime.GC() // what came before is not collected on this one's time
	started := processTime(tb)
	work()
	return processTime(tb) - started
}

// processTime is the CPU time the process has used.
func processTime(tb testing.TB) time.Duration {
	tb.Helper()
	var used syscall.Rusage
	require.NoError(tb, syscall.Getrusage(syscall.RUSAGE_SELF, &used))
	return time.Duration(used.Utime.Nano() + used.Stime.Nano())
}
