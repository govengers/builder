package datadir_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/datadir"
)

func TestAProbeLeavesNothingAndFailsWithoutTheDirectory(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()

	require.NoError(t, datadir.Probe(directory))

	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Error(t, datadir.Probe(filepath.Join(directory, "missing")))
}

// watched runs a Watch with the check the test gives and answers each state it tells.
func watched(t *testing.T, bound time.Duration, check func() error) <-chan datadir.CheckState {
	t.Helper()
	states := make(chan datadir.CheckState)
	ctx, stop := context.WithCancel(t.Context())
	watch, err := datadir.NewWatch(&datadir.WatchOptions{
		Directory: t.TempDir(), Every: time.Millisecond, Bound: bound,
		Check: func(string) error { return check() },
		Checked: func(state datadir.CheckState) {
			select {
			case states <- state:
			case <-ctx.Done():
			}
		},
	})
	require.NoError(t, err)
	require.False(t, watch.State().Healthy, "not before a check passed")
	done := make(chan struct{})
	go func() {
		defer close(done)
		watch.Run(ctx)
	}()
	t.Cleanup(func() {
		stop()
		<-done
	})
	return states
}

func TestADirectoryIsUnhealthyAfterTwoFailuresInARow(t *testing.T) {
	t.Parallel()
	results := []error{errors.New("first"), nil, errors.New("one"), nil, errors.New("one"), errors.New("two"), errors.New("three"), nil}
	expected := []bool{false, true, true, true, true, false, false, true}
	var next atomic.Int32
	states := watched(t, time.Minute, func() error { return results[int(next.Add(1)-1)%len(results)] })

	for index, healthy := range expected {
		state := <-states
		assert.Equal(t, healthy, state.Healthy, "check %d", index)
		assert.Equal(t, results[index], state.Err, "check %d", index)
	}
}

// A check that hangs fails at its bound and again after each further one, and no second check
// starts beside it.
func TestAHangingCheckTakesTheDirectoryOutAndIsNotDoubled(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var checks atomic.Int32
	states := watched(t, 20*time.Millisecond, func() error {
		if checks.Add(1) == 2 {
			<-release
		}
		return nil
	})
	require.True(t, (<-states).Healthy)

	require.True(t, (<-states).Healthy, "one failure")
	state := <-states
	require.False(t, state.Healthy)
	require.Error(t, state.Err)
	require.Equal(t, int32(2), checks.Load())

	close(release)
	require.Eventually(t, func() bool { return (<-states).Healthy }, 5*time.Second, time.Millisecond)
}

// Probe makes a file of its own: it neither empties nor removes one that is there, whatever its
// name, and follows no link.
func TestAProbeTouchesNoFileThatIsThere(t *testing.T) {
	t.Parallel()
	directory, elsewhere := t.TempDir(), filepath.Join(t.TempDir(), "kept")
	require.NoError(t, os.WriteFile(elsewhere, []byte("kept"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "probe"), []byte("mine"), 0o600))
	require.NoError(t, os.Symlink(elsewhere, filepath.Join(directory, ".probe-")))

	require.NoError(t, datadir.Probe(directory))

	for path, content := range map[string]string{filepath.Join(directory, "probe"): "mine", elsewhere: "kept"} {
		read, err := os.ReadFile(path) //nolint:gosec // G304: the test's own files
		require.NoError(t, err)
		require.Equal(t, content, string(read))
	}
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	require.Len(t, entries, 2, "its own file is gone")
}

// One slow check is one failure: what it says when it comes back after its bound is dropped.
func TestASlowCheckCountsOnce(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var checks atomic.Int32
	states := watched(t, 500*time.Millisecond, func() error {
		if checks.Add(1) == 2 {
			<-release
		}
		return nil
	})
	require.True(t, (<-states).Healthy)
	state := <-states
	require.Error(t, state.Err)
	require.True(t, state.Healthy, "one failure")

	close(release)

	state = <-states
	require.NoError(t, state.Err, "the next check's answer, not the late one's")
	require.True(t, state.Healthy)
}

// The checks follow each other from start to start, so a slow one does not put the next off.
func TestTheNextCheckIsDueFromTheStartOfTheLast(t *testing.T) {
	t.Parallel()
	starts := make(chan time.Time, 8)
	var running sync.WaitGroup
	watch, err := datadir.NewWatch(&datadir.WatchOptions{
		Directory: t.TempDir(), Every: time.Second, Bound: time.Minute,
		Check: func(string) error {
			running.Add(1)
			defer running.Done()
			select {
			case starts <- time.Now():
			default:
			}
			time.Sleep(time.Second)
			return nil
		},
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		watch.Run(ctx)
	}()
	defer func() {
		stop()
		<-done
		running.Wait() // the last check outlives Run
	}()

	first := <-starts

	require.Less(t, (<-starts).Sub(first), 1900*time.Millisecond)
}

// A server killed during a check left its probe's file: the next one removes it, and nothing whose
// name only looks like one.
func TestAWatchRemovesTheFilesOfKilledProbes(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	left := ".probe-ABCDEFGHIJKLMNOPQRSTUVWX27"
	kept := []string{"probe", ".probe-", ".probe-mine", ".probe-zyxwvutsrqponmlkjihgfedc27", left + "x", "x" + left}
	for _, name := range append([]string{left}, kept...) {
		require.NoError(t, os.WriteFile(filepath.Join(directory, name), nil, 0o600))
	}
	checked := make(chan datadir.CheckState, 1)
	watch, err := datadir.NewWatch(&datadir.WatchOptions{
		Directory: directory, Every: time.Hour, Bound: time.Minute,
		Checked: func(state datadir.CheckState) { checked <- state },
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		watch.Run(ctx)
	}()
	defer func() {
		stop()
		<-done
	}()

	require.NoError(t, (<-checked).Err)

	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	require.ElementsMatch(t, kept, names)
}
