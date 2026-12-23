package runlog

import (
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// A copy's size and its Close do not wait for a write under way: the append finishes the close,
// and the claim holds until its bytes are counted (B89, B128).
func TestACopyClosedDuringAnAppendKeepsItsClaimUntilItEnds(t *testing.T) {
	logs, err := New(&Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	run := uuid.New()
	copier, err := logs.Copy(run, 2)
	require.NoError(t, err)
	opened, release := make(chan struct{}), make(chan struct{})
	logs.made = func() { close(opened); <-release }
	done := make(chan error, 1)
	go func() { _, err := copier.Append(0, []byte("one")); done <- err }()
	<-opened
	require.Zero(t, copier.Size())
	require.NoError(t, copier.Close())
	look, err := logs.Look(run, 2, uuid.Nil)
	require.NoError(t, err)
	require.True(t, look.Claimed)
	close(release)
	require.NoError(t, <-done)
	look, err = logs.Look(run, 2, uuid.Nil)
	require.NoError(t, err)
	require.False(t, look.Claimed)
	require.Equal(t, int64(3), look.Size)
}

// Whichever of a Close and the appends goes first, the claim is released and nothing is written
// after.
func TestACopyClosedAmongAppendsIsReleased(t *testing.T) {
	logs, err := New(&Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	for range 1500 {
		run := uuid.New()
		copier, err := logs.Copy(run, 1)
		require.NoError(t, err)
		var working sync.WaitGroup
		for range 3 {
			working.Go(func() { _, _ = copier.Append(0, []byte("abc")) })
		}
		working.Go(func() { _ = copier.Close() })
		working.Wait()
		look, err := logs.Look(run, 1, uuid.Nil)
		require.NoError(t, err)
		require.False(t, look.Claimed, "nobody released the claim")
		_, err = copier.Append(3, []byte("x"))
		require.ErrorIs(t, err, ErrClosed)
	}
}
