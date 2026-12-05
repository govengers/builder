package testdatabase

import (
	"errors"
	"net"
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
	pid, err := database.postmaster()
	require.NoError(t, err, "the cleanup's kill recognises the real postmaster")
	require.Positive(t, pid)
	database.Stop(t)
	err = database.pgctl(t.Context(), 10*time.Second, "stop", "-m", "fast")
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

// standIn is the stand-in postmaster of a stalled cluster, reaped by a goroutine of its own as
// soon as it ends, so no wait for it can hang a test.
type standIn struct {
	done chan struct{}
	err  error // how it ended, set before done is closed
}

// ended answers whether the stand-in ended within, and how.
func (s *standIn) ended(within time.Duration) (bool, error) {
	select {
	case <-s.done:
		return true, s.err
	case <-time.After(within):
		return false, nil
	}
}

// stalled is a cluster whose pg_ctl never answers, with a stand-in postmaster whose command line
// names directory as its -D (a real postmaster's names its data directory), or none. The stand-in
// runs in a process group of its own, which the test's end kills and reaps whole, also when the
// test failed.
func stalled(t *testing.T, directory func(data string) string) (*Restartable, *standIn) {
	t.Helper()
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "bin"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, "bin", "pg_ctl"), []byte("#!/bin/sh\nexec sleep 1000\n"), 0o700)) //nolint:gosec // G306: a program
	data := filepath.Join(root, "data")
	require.NoError(t, os.Mkdir(data, 0o700))
	arguments := []string{"-c", "while :; do sleep 1; done", "postgres"}
	if directory != nil {
		arguments = append(arguments, "-D", directory(data))
	}
	postmaster := exec.Command("sh", arguments...) //nolint:noctx // the test's own stand-in, ended by the test
	postmaster.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	require.NoError(t, postmaster.Start())
	stand := &standIn{done: make(chan struct{})}
	go func() {
		stand.err = postmaster.Wait()
		close(stand.done)
	}()
	t.Cleanup(func() {
		_ = syscall.Kill(-postmaster.Process.Pid, syscall.SIGKILL) // the group: the stand-in and its sleep
		if ended, _ := stand.ended(5 * time.Second); !ended {
			t.Errorf("the stand-in postmaster %d outlived a SIGKILL of its group", postmaster.Process.Pid)
		}
	})
	require.NoError(t, os.WriteFile(filepath.Join(data, "postmaster.pid"), []byte(strconv.Itoa(postmaster.Process.Pid)+"\n"+data+"\n"), 0o600))
	return &Restartable{
		binaries: root, data: data, serverLog: filepath.Join(root, "postgres.log"), output: &lockedBuffer{},
		fastStop: time.Second, immediateStop: time.Second, killGrace: 100 * time.Millisecond, waitGrace: 100 * time.Millisecond,
	}, stand
}

// The cleanup ends within its bounds even when pg_ctl never answers: both stops give up, and the
// postmaster is killed.
func TestTheCleanupKillsAPostmasterWhosePgCtlStalls(t *testing.T) {
	t.Parallel()
	restartable, stand := stalled(t, func(data string) string { return data })
	began := time.Now()
	restartable.stopForGood()
	require.Less(t, time.Since(began), 2*(time.Second+restartable.killGrace+restartable.waitGrace)+5*time.Second, "both stops gave up within their bounds")
	ended, err := stand.ended(5 * time.Second)
	if !ended {
		t.Fatalf("the postmaster lives 5s after the cleanup: it was not found to kill (is ps refused here?); output: %s", restartable.output.String())
	}
	var exited *exec.ExitError
	require.True(t, errors.As(err, &exited), "the postmaster ended: %v", err)
	require.Equal(t, syscall.SIGKILL, exited.Sys().(syscall.WaitStatus).Signal(), "killed") //nolint:forcetypeassert // a WaitStatus on unix
}

// The kill is for this cluster's postmaster only: a process that names no data directory, or
// another one whose path merely begins with this one's, is left alone.
func TestTheCleanupKillsNoProcessThatIsNotThisClustersPostmaster(t *testing.T) {
	t.Parallel()
	for name, directory := range map[string]func(string) string{
		"none":   nil,
		"prefix": func(data string) string { return data + "-other" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			restartable, stand := stalled(t, directory)
			restartable.stopForGood()
			if ended, err := stand.ended(time.Second); ended { // it lives on; the test's end kills it
				t.Fatalf("the other process was killed: %v", err)
			}
		})
	}
}

// A data directory whose path holds whitespace is refused: ps would print it as several tokens,
// and the -D match would no longer name one path.
func TestADataPathWithWhitespaceIsRefused(t *testing.T) {
	t.Parallel()
	require.NoError(t, tokenPath("/tmp/TestA/001/data"))
	for _, path := range []string{"/tmp/a b/data", "/tmp/a\tb", "/tmp/a\nb"} {
		require.ErrorContains(t, tokenPath(path), "whitespace", path)
	}
}

// A port taken between its pick and the first start is no failure: the first start picks another
// (a parallel test's listener took it on CI: "process already listening on port"). Not parallel:
// it replaces how ports are picked.
func TestAPortTakenBeforeTheFirstStartIsReplaced(t *testing.T) {
	var configuration net.ListenConfig
	taken, err := configuration.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = taken.Close() })
	takenPort := uint32(taken.Addr().(*net.TCPAddr).Port) //nolint:gosec,forcetypeassert // G115: a TCP port fits 32 bits; a TCP listener
	picks := 0
	pickPort = func(t *testing.T) uint32 {
		if picks++; picks == 1 {
			return takenPort
		}
		return freePort(t)
	}
	t.Cleanup(func() { pickPort = freePort })

	restartable := NewRestartable(t)
	require.Equal(t, 2, picks, "a second port was picked")
	require.NotEqual(t, takenPort, restartable.port)
}
