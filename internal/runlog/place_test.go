package runlog_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runlog"
)

func contentOf(content string) func(func([]byte) error) error {
	return func(put func([]byte) error) error { return put([]byte(content)) }
}

func onDisk(t *testing.T, logs *runlog.Logs, run uuid.UUID) string {
	t.Helper()
	data, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	return string(data)
}

// A log that is placed is whole in its place, and its followers hear of it.
func TestAPlacedLogIsHeardOfByItsFollowers(t *testing.T) {
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	defer func() { require.NoError(t, follower.Close()) }()

	placed, err := logs.Place(t.Context(), run, contentOf("one\ntwo\n"))

	require.NoError(t, err)
	require.True(t, placed)
	require.Equal(t, "one\ntwo\n", onDisk(t, logs, run))
	size, _, err := follower.State()
	require.NoError(t, err)
	require.EqualValues(t, 8, size)
}

// What is not longer than the file, or comes while a writer has the log, is dropped.
func TestAPlacedLogNeverShortensOneThatIsThere(t *testing.T) {
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	placed, err := logs.Place(t.Context(), run, contentOf("one\ntwo\n"))
	require.NoError(t, err)
	require.True(t, placed)

	placed, err = logs.Place(t.Context(), run, contentOf("one\n"))
	require.NoError(t, err)
	require.False(t, placed)
	writer, err := logs.Create(run)
	require.NoError(t, err)
	placed, err = logs.Place(t.Context(), run, contentOf("another and longer\n"))
	require.NoError(t, err)
	require.False(t, placed)

	require.NoError(t, writer.Close())
	require.Equal(t, "one\ntwo\n", onDisk(t, logs, run))
}

// Who comes while a log is coming waits for it and collects nothing of its own.
func TestALogComesIntoItsPlaceOnceAtATime(t *testing.T) {
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	collecting, let := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		_, err := logs.Place(context.Background(), run, func(put func([]byte) error) error {
			close(collecting)
			<-let
			return put([]byte("one\n"))
		})
		first <- err
	}()
	<-collecting
	time.AfterFunc(50*time.Millisecond, func() { close(let) })

	placed, err := logs.Place(t.Context(), run, func(func([]byte) error) error { return errors.New("collected twice") })

	require.NoError(t, err)
	require.False(t, placed)
	require.Equal(t, "one\n", onDisk(t, logs, run))
	require.NoError(t, <-first)
}

// A run housekeeping takes while its log is coming gets none.
func TestAPrunedRunsLogIsNotPlaced(t *testing.T) {
	logs := newLogs(t, 0, 0)
	run := uuid.New()

	placed, err := logs.Place(t.Context(), run, func(put func([]byte) error) error {
		logs.Prune(run)
		logs.Settle(run)
		return put([]byte("one\n"))
	})

	require.ErrorIs(t, err, runlog.ErrPruned)
	require.False(t, placed)
	require.NoFileExists(t, logs.Path(run))
}

// A log whose sync fails leaves nothing in the place, and nothing beside it.
func TestALogThatCannotBeSyncedIsNotPlaced(t *testing.T) {
	full := errors.New("the disk is full")
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir(), Sync: func(*os.File) error { return full }})
	require.NoError(t, err)
	run := uuid.New()

	placed, err := logs.Place(t.Context(), run, contentOf("one\n"))

	require.ErrorIs(t, err, full)
	require.False(t, placed)
	entries, err := os.ReadDir(logs.Directory(run))
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestAFilledLogKeepsItsLength(t *testing.T) {
	require.Equal(t, "abnote\x00\x00\n", string(runlog.Filled([]byte("ab"), "note", 9)))
	require.Equal(t, "abn\n", string(runlog.Filled([]byte("ab"), "note", 4)))
}

// What a process that died while it placed a log left beside it goes as the logs are opened.
func TestALogLeftUnplacedGoesAtTheStart(t *testing.T) {
	directory := t.TempDir()
	logs, err := runlog.New(&runlog.Options{DataDirectory: directory})
	require.NoError(t, err)
	run := uuid.New()
	require.NoError(t, os.MkdirAll(logs.Directory(run), 0o750))
	left := filepath.Join(directory, "unplaced", run.String()+"-123")
	require.NoError(t, os.MkdirAll(filepath.Dir(left), 0o750))
	require.NoError(t, os.WriteFile(left, []byte("half"), 0o600))
	require.NoError(t, os.WriteFile(logs.Path(run), []byte("whole\n"), 0o600))

	_, err = runlog.New(&runlog.Options{DataDirectory: directory})

	require.NoError(t, err)
	require.NoFileExists(t, left)
	require.FileExists(t, logs.Path(run))
}

// A follower that read from the file a placed log replaced reads on in the new one.
func TestAFollowerOfAReplacedFileReadsOnInTheNewOne(t *testing.T) {
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	run := uuid.New()
	_, err = logs.Place(t.Context(), run, contentOf("one\n"))
	require.NoError(t, err)
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	defer func() { require.NoError(t, follower.Close()) }()
	data := make([]byte, 4)
	_, err = follower.ReadAt(data, 0)
	require.NoError(t, err)
	placed, err := logs.Place(t.Context(), run, contentOf("one\ntwo\n"))
	require.NoError(t, err)
	require.True(t, placed)

	_, err = follower.ReadAt(data, 4)

	require.NoError(t, err)
	require.Equal(t, "two\n", string(data))
}
