package testapplication

import (
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// failures is a testing.TB that records a Fatalf and ends the calling goroutine, as t.Fatalf does.
type failures struct {
	testing.TB
	failed string
}

func (f *failures) Helper() {}

func (f *failures) Fatalf(format string, arguments ...any) {
	f.failed = format
	runtime.Goexit()
}

func TestReceiveAnswersTheValueThatCame(t *testing.T) {
	t.Parallel()
	values := make(chan int, 1)
	values <- 7
	require.Equal(t, 7, Receive(t, values, time.Second, "the value"))
}

func TestReceiveFailsOnceNothingCameWithinItsBound(t *testing.T) {
	t.Parallel()
	recorder := &failures{TB: t}
	ended := make(chan struct{})
	started := time.Now()
	go func() {
		defer close(ended)
		Receive(recorder, make(chan struct{}), 50*time.Millisecond, "the pause")
	}()
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("Receive waited past its bound")
	}
	require.Equal(t, "%s: nothing within %s", recorder.failed, "it failed")
	require.GreaterOrEqual(t, time.Since(started), 50*time.Millisecond, "not before its bound")
}
