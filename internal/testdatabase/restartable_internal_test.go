package testdatabase

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A failed stop reports the server's own log, the first stop a test makes included: here a second
// stop fails (nothing runs), and its report carries the shutdown the test's first stop logged.
func TestAFailedStopReportsTheServersLogOfTheFirstStop(t *testing.T) {
	t.Parallel()
	database := NewRestartable(t)
	database.Stop(t)
	err := database.pgctl(t.Context(), 10*time.Second, "stop", "-m", "fast")
	require.Error(t, err)
	require.ErrorContains(t, err, "the server's log:")
	require.ErrorContains(t, err, "database system is shut down", "the shutdown of the test's first stop is in the log")
}

// A stop or start gets maximumOperation, or what the test's deadline leaves beside the whole
// cleanup; with less than minimumOperation left it is refused instead of running into go test's
// -timeout.
func TestAnOperationTheDeadlineCannotHoldIsRefused(t *testing.T) {
	t.Parallel()
	now := time.Now()
	bound, err := operationWithin(now, time.Time{}, false)
	require.NoError(t, err)
	require.Equal(t, maximumOperation, bound)
	bound, err = operationWithin(now, now.Add(cleanupReserve+30*time.Second), true)
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, bound)
	_, err = operationWithin(now, now.Add(cleanupReserve+minimumOperation-time.Second), true)
	require.ErrorContains(t, err, "the test's deadline leaves")
}

// stalled is a cluster whose pg_ctl never answers, with a stand-in postmaster whose command line
// names the data directory (-D) when named, as a real postmaster's does.
func stalled(t *testing.T, named bool) (*Restartable, *exec.Cmd) {
	t.Helper()
	directory := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(directory, "bin"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "bin", "pg_ctl"), []byte("#!/bin/sh\nexec sleep 1000\n"), 0o700)) //nolint:gosec // G306: a program
	data := filepath.Join(directory, "data")
	require.NoError(t, os.Mkdir(data, 0o700))
	arguments := []string{"-c", "while :; do sleep 1; done", "postgres"}
	if named {
		arguments = append(arguments, "-D", data)
	}
	postmaster := exec.Command("sh", arguments...) //nolint:noctx // the test's own stand-in, ended by the test
	require.NoError(t, postmaster.Start())
	t.Cleanup(func() { _ = postmaster.Process.Kill() })
	require.NoError(t, os.WriteFile(filepath.Join(data, "postmaster.pid"), []byte(strconv.Itoa(postmaster.Process.Pid)+"\n"+data+"\n"), 0o600))
	return &Restartable{
		binaries: directory, data: data, serverLog: filepath.Join(directory, "postgres.log"), output: &lockedBuffer{},
		fastStop: time.Second, immediateStop: time.Second,
	}, postmaster
}

// The cleanup ends within its bounds even when pg_ctl never answers: both stops give up, and the
// postmaster is killed.
func TestTheCleanupKillsAPostmasterWhosePgCtlStalls(t *testing.T) {
	t.Parallel()
	restartable, postmaster := stalled(t, true)
	began := time.Now()
	restartable.stopForGood()
	took := time.Since(began)
	require.Less(t, took, 2*(time.Second+killGrace+waitGrace)+5*time.Second, "both stops gave up within their bounds")
	err := postmaster.Wait()
	var exited *exec.ExitError
	require.True(t, errors.As(err, &exited), "the postmaster ended: %v", err)
	require.Equal(t, syscall.SIGKILL, exited.Sys().(syscall.WaitStatus).Signal(), "killed") //nolint:forcetypeassert // a WaitStatus on unix
}

// The kill is for this cluster's postmaster only: a pid that names another process is left alone.
func TestTheCleanupKillsNoProcessThatIsNotThisClustersPostmaster(t *testing.T) {
	t.Parallel()
	restartable, other := stalled(t, false)
	restartable.stopForGood()
	require.NoError(t, other.Process.Signal(syscall.Signal(0)), "the other process lives")
}
