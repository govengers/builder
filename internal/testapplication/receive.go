package testapplication

import (
	"testing"
	"time"
)

// Receive answers the next value of values, or fails the test once within passed without one: a bare
// receive in a test body would wait until go test's -timeout, whose panic names no cause. A closed
// channel answers at once with its zero value, as a receive does: a test waits for a close with it.
func Receive[T any](tb testing.TB, values <-chan T, within time.Duration, what string) T {
	tb.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(within):
		tb.Fatalf("%s: nothing within %s", what, within)
		var none T
		return none
	}
}
