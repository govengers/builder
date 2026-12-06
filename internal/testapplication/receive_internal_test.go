package testapplication

import (
	"fmt"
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
	f.failed = fmt.Sprintf(format, arguments...)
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
	require.Equal(t, "the pause: nothing within 50ms", recorder.failed, "it failed, naming what never came and its bound")
	require.GreaterOrEqual(t, time.Since(started), 50*time.Millisecond, "not before its bound")
}

func TestReceiveAnswersAClosedChannelWithItsZeroValue(t *testing.T) {
	t.Parallel()
	closed := make(chan struct{})
	close(closed)
	require.Equal(t, struct{}{}, Receive(t, closed, time.Second, "the close"), "a wait for a close")
	numbers := make(chan int)
	close(numbers)
	require.Zero(t, Receive(t, numbers, time.Second, "the close"))
}

func TestSendHandsTheValueToItsReader(t *testing.T) {
	t.Parallel()
	values := make(chan int)
	go func() { Send(t, values, 7, time.Second, "the value") }()
	require.Equal(t, 7, Receive(t, values, time.Second, "the value"))
}

func TestSendFailsOnceNobodyTookItWithinItsBound(t *testing.T) {
	t.Parallel()
	recorder := &failures{TB: t}
	ended := make(chan struct{})
	started := time.Now()
	go func() {
		defer close(ended)
		Send(recorder, make(chan struct{}), struct{}{}, 50*time.Millisecond, "the resume")
	}()
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("Send waited past its bound")
	}
	require.Equal(t, "the resume: nobody took it within 50ms", recorder.failed)
	require.GreaterOrEqual(t, time.Since(started), 50*time.Millisecond, "not before its bound")
}
