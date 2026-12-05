package testapplication

import (
	"testing"
	"time"
)

// Receive answers the next value of values, or fails the test once within passed without one: a bare
// receive in a test body would wait until go test's -timeout, whose panic names no cause.
func Receive[T any](test testing.TB, values <-chan T, within time.Duration, what string) T {
	test.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(within):
		test.Fatalf("%s: nothing within %s", what, within)
		var none T
		return none
	}
}
