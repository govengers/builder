package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// heldLook answers its number once it is let go.
type heldLook struct {
	looks   atomic.Int64
	answers chan error
}

func (h *heldLook) look(ctx context.Context) (int64, error) {
	number := h.looks.Add(1)
	select {
	case err := <-h.answers:
		return number, err
	case <-ctx.Done():
		return number, ctx.Err()
	}
}

// answered asks in the background and answers what came.
func answered(ctx context.Context, shared *sharedLook[int64]) <-chan int64 {
	got := make(chan int64, 1)
	go func() {
		number, err := shared.get(ctx)
		if err != nil {
			number = -1
		}
		got <- number
	}()
	return got
}

func TestWhoAsksWhileALookIsUnderWayTakesTheNextOne(t *testing.T) {
	t.Parallel()
	held := &heldLook{answers: make(chan error)}
	shared := &sharedLook[int64]{look: held.look}
	leaving, leave := context.WithCancel(t.Context())
	first := answered(leaving, shared)
	require.Eventually(t, func() bool { return held.looks.Load() == 1 }, time.Minute, time.Millisecond)
	var later []<-chan int64
	for range 50 {
		later = append(later, answered(t.Context(), shared))
	}
	require.Eventually(t, func() bool {
		shared.mutex.Lock()
		defer shared.mutex.Unlock()
		return shared.coming != nil
	}, time.Minute, time.Millisecond)
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo // all fifty are to have asked: nothing says so

	leave()
	require.Equal(t, int64(-1), <-first, "who goes away waits no more")
	held.answers <- nil // the look it asked for is still under way, and ends
	held.answers <- nil

	for _, got := range later {
		require.Equal(t, int64(2), <-got)
	}
	require.Equal(t, int64(2), held.looks.Load())
}

func TestAnAnswerServesWhoAsksSoonAfterAndAFailureNobody(t *testing.T) {
	t.Parallel()
	held := &heldLook{answers: make(chan error, 3)}
	shared := &sharedLook[int64]{look: held.look, keeps: time.Hour}
	held.answers <- errors.New("no record")
	held.answers <- nil

	require.Equal(t, int64(-1), <-answered(t.Context(), shared))
	require.Equal(t, int64(2), <-answered(t.Context(), shared))
	var all sync.WaitGroup
	for range 20 {
		all.Go(func() {
			number, err := shared.get(context.Background())
			if err != nil || number != 2 {
				t.Errorf("look %d: %v", number, err)
			}
		})
	}
	all.Wait()
}
