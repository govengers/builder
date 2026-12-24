package replica

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// What is said of a key is said one job after the other, each with its own count of failures,
// though further changes of the key come in and other workers wait for one (B166).
func TestAKeysResultsAreReportedInOrder(t *testing.T) {
	t.Parallel()
	jobs := newQueue(time.Microsecond)
	ctx, stop := context.WithCancel(t.Context())
	var reporting, overlapped atomic.Int32
	var mutex sync.Mutex
	var reported []int
	change := func() {
		jobs.add(&job{key: "one", since: time.Now(), run: func(context.Context, int) error { return errors.New("no") }})
	}
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			jobs.work(ctx, func(_ string, failures int, _ error) {
				if reporting.Add(1) > 1 {
					overlapped.Add(1)
				}
				mutex.Lock()
				reported = append(reported, failures)
				mutex.Unlock()
				change()
				time.Sleep(100 * time.Microsecond)
				reporting.Add(-1)
			})
		})
	}
	change()
	require.Eventually(t, func() bool {
		mutex.Lock()
		defer mutex.Unlock()
		return len(reported) >= 200
	}, 30*time.Second, time.Millisecond)
	stop()
	workers.Wait()

	require.Zero(t, overlapped.Load())
	for index, failures := range reported {
		require.Equal(t, index+1, failures)
	}
}

// What a change told now asks for goes ahead of the list's backlog, which is worked off newest
// first (B166).
func TestChangesToldGoBeforeTheListAndItsNewestFirst(t *testing.T) {
	t.Parallel()
	jobs := newQueue(time.Microsecond)
	var mutex sync.Mutex
	var ran []string
	var sequence uint64
	add := func(key string, listed bool) {
		sequence++
		jobs.add(&job{key: key, sequence: sequence, since: time.Now(), listed: listed, run: func(context.Context, int) error {
			mutex.Lock()
			defer mutex.Unlock()
			ran = append(ran, key)
			return nil
		}})
	}
	add("listed 1", true)
	add("listed 2", true)
	add("listed 3", true)
	add("told 1", false)
	add("told 2", false)
	add("listed 1", false) // told again while it waited in the list: it goes with the told

	ctx, stop := context.WithCancel(t.Context())
	var worker sync.WaitGroup
	worker.Go(func() { jobs.work(ctx, func(string, int, error) {}) })
	require.Eventually(t, func() bool {
		mutex.Lock()
		defer mutex.Unlock()
		return len(ran) == 5
	}, 30*time.Second, time.Millisecond)
	stop()
	worker.Wait()

	require.Equal(t, []string{"told 1", "told 2", "listed 1", "listed 3", "listed 2"}, ran)
}
