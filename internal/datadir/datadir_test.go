package datadir_test

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/datadir"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func never(string) { panic("not expected") }

// An id is written once and read by every spelling of its directory; an empty or broken file is
// replaced, told first, and a leftover staged file of a crash is no obstacle.
func TestAnIDIsWrittenOnceAndAnIDThatNeverWasReplaced(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	first, err := datadir.ID(directory, "instance-id", never)
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, first)
	again, err := datadir.ID(filepath.Join(directory, ".", "sub", ".."), "instance-id", never)
	require.NoError(t, err)
	require.Equal(t, first, again, "another spelling of the same directory, the same id")
	_, err = os.Stat(filepath.Join(directory, "instance-id.new"))
	require.ErrorIs(t, err, os.ErrNotExist, "nothing staged stays")

	for _, content := range []string{"", "not an id\n"} {
		broken := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(broken, "instance-id"), []byte(content), 0o600))
		var told string
		replaced, err := datadir.ID(broken, "instance-id", func(path string) { told = path })
		require.NoError(t, err, "an id that never was is replaced")
		require.NotEqual(t, uuid.Nil, replaced)
		require.Equal(t, filepath.Join(broken, "instance-id"), told, "and told")
		kept, err := datadir.ID(broken, "instance-id", never)
		require.NoError(t, err)
		require.Equal(t, replaced, kept)
	}

	crashed := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(crashed, "instance-id.new"), []byte("half"), 0o600)) // a crash before the link
	id, err := datadir.ID(crashed, "instance-id", never)
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, id)
}

// A second process waits for the lock, told first, and gets it once the first ends; a wait ended
// by its context ends the call.
func TestASecondProcessWaitsForTheLock(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "agent")
	first, err := datadir.Lock(t.Context(), directory, "lock", never)
	require.NoError(t, err)
	waiting := make(chan string, 1)
	second := make(chan error, 1)
	var secondLock *datadir.Held
	go func() {
		var err error
		secondLock, err = datadir.Lock(t.Context(), directory, "lock", func(path string) { waiting <- path })
		second <- err
	}()
	require.Equal(t, filepath.Join(directory, "lock"), <-waiting, "told it waits, a standby")
	select {
	case err := <-second:
		t.Fatalf("the second process took the lock while the first held it: %v", err)
	default:
	}
	require.NoError(t, first.Unlock())
	require.NoError(t, <-second, "the lock goes to the one that waited")
	require.NoError(t, secondLock.Unlock())

	held, err := datadir.Lock(t.Context(), directory, "lock", never)
	require.NoError(t, err)
	stopping, stop := context.WithCancel(t.Context())
	stop()
	_, err = datadir.Lock(stopping, directory, "lock", func(string) {})
	require.ErrorIs(t, err, context.Canceled, "a wait stopped by its context ends the call")
	require.NoError(t, held.Unlock()) // the stopped wait's flock gets the lock and ends with the process
}

// Unlock releases the lock at once though another descriptor of the file is still open, as a
// child forked before its exec holds one: a standby then takes the lock.
func TestUnlockReleasesTheLockThoughACopyOfItsDescriptorIsOpen(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	lock, err := datadir.Lock(t.Context(), directory, "lock", func(string) {})
	require.NoError(t, err)
	copied, err := syscall.Dup(int(datadir.FileOf(lock).Fd())) // a forked child's copy, before its exec closes it
	require.NoError(t, err)
	defer func() { require.NoError(t, syscall.Close(copied)) }()

	require.NoError(t, lock.Unlock())
	require.ErrorIs(t, datadir.FileOf(lock).Close(), os.ErrClosed, "Unlock closes the file too")

	standby, err := os.OpenFile(filepath.Join(directory, "lock"), os.O_RDWR, 0) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	defer func() { require.NoError(t, standby.Close()) }()
	require.NoError(t, syscall.Flock(int(standby.Fd()), syscall.LOCK_EX|syscall.LOCK_NB), "the lock is free for a standby")
}

// A second Unlock fails: its caller records the failed release, degraded, on its event.
func TestASecondUnlockFails(t *testing.T) {
	t.Parallel()
	lock, err := datadir.Lock(t.Context(), t.TempDir(), "lock", func(string) {})
	require.NoError(t, err)
	require.NoError(t, lock.Unlock())
	require.Error(t, lock.Unlock(), "the file is closed: nothing to release")
}

// A read tells a missing id from a damaged one, which stays as it is for a person to restore.
func TestLookupRefusesADamagedIDAndLeavesIt(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	id, err := datadir.Lookup(directory, "installation")
	require.NoError(t, err)
	require.Equal(t, uuid.Nil, id)

	path := filepath.Join(directory, "installation")
	require.NoError(t, os.WriteFile(path, []byte("damaged"), 0o600))
	_, err = datadir.Lookup(directory, "installation")
	require.ErrorContains(t, err, "installation holds no id")
	content, err := os.ReadFile(path) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	require.Equal(t, "damaged", string(content))
}
