package runlog_test

import (
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runlog"
)

// closed says whether a channel of a look is closed.
func closed(channel <-chan struct{}) bool {
	select {
	case <-channel:
		return true
	default:
		return false
	}
}

// A copy claims its log before the first byte, one that cannot open its file too, and each fence
// of an assignment has a log of its own (B128).
func TestACopyClaimsItsLogBeforeItOpensIt(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	require.NoError(t, os.MkdirAll(logs.PathOf(run, 2), 0o750)) // no file opens there

	second, err := logs.Copy(run, 2)
	require.NoError(t, err)
	_, err = second.Append(0, []byte("next"))
	require.Error(t, err)

	look, err := logs.Look(run, 2, uuid.Nil)
	require.NoError(t, err)
	require.True(t, look.Claimed)
	first, err := logs.Look(run, 1, uuid.Nil)
	require.NoError(t, err)
	require.False(t, first.Claimed)

	require.NoError(t, os.Remove(logs.PathOf(run, 2)))
	_, err = second.Append(0, []byte("next")) // tried again
	require.NoError(t, err)
	require.True(t, closed(look.Changed))
	require.NoError(t, second.Close())
	require.True(t, closed(look.Released))
	look, err = logs.Look(run, 2, uuid.Nil)
	require.NoError(t, err)
	require.False(t, look.Claimed)
	require.Equal(t, int64(4), look.Size)
	require.Equal(t, logs.Path(run)+".2", logs.PathOf(run, 2))
}

// What a journal appends is in the file, and readers hear of it only once they are woken: the
// record counts it first. It is cut back to what the record counts.
func TestAJournalShowsItsPartsOnceWoken(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 8, 8)
	run := uuid.New()
	look, err := logs.Look(run, 1, uuid.Nil)
	require.NoError(t, err)
	journal, err := logs.Journal(run)
	require.NoError(t, err)
	_, err = logs.Journal(run)
	require.ErrorIs(t, err, runlog.ErrWriting, "it has one writer")

	require.Equal(t, int64(8), journal.Room())
	require.NoError(t, journal.Append([]byte("counted, not")))
	require.Zero(t, journal.Room())
	require.False(t, closed(look.Changed))
	logs.Wake(run)
	require.NoError(t, journal.Truncate(7))
	require.NoError(t, journal.Truncate(100), "it is never made longer")
	require.Equal(t, int64(7), journal.Size())
	require.NoError(t, journal.Close())

	written, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, "counted", string(written))

	logs.Prune(run)
	defer logs.Unprune(run)
	_, err = logs.Journal(run)
	require.ErrorIs(t, err, runlog.ErrPruned)
}
